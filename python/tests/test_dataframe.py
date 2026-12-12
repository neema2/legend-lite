"""The dataframe API on a frame's Table (legend_lite/_dataframe.py, _dataframe_sql.py). A dataframe expression is handed
to the compiler as its SQL island: Postgres SQL the dataframe's own library writes, which the compiler reads as Postgres
means it and plans. So what is tested is what a user is answered, on a frame with a missing value in every kind of
column: each case states its rows. An expression's columns are typed alike by the dataframe and by the compiler; what
the island does not read yet is the compiler's refusal, by name and with the SQL it read, each such shape a row of a
ledger (UNREAD); what this API refuses itself is refused before anything is planned; and the Table's own names answer
as they did."""

import copy
import datetime
import math
import os
import random
import struct
import subprocess
import sys
import textwrap
import unittest
from decimal import Decimal
from typing import Any

import ibis
import ibis.common.exceptions as ibis_exceptions
import ibis.expr.datatypes as dt
import pandas as pd
import pyarrow as pa

import legend_lite as ll
from legend_lite import compiler


def moment(day: int, hour: int = 12, minute: int = 30, microsecond: int = 0) -> datetime.datetime:
    """A moment of January 2026 that names no zone, as a frame's own timestamps name none."""
    return datetime.datetime(2026, 1, day, hour, minute, 0, microsecond)  # noqa: DTZ001 -- zone-less on purpose


def day(of_january: int) -> datetime.date:
    return datetime.date(2026, 1, of_january)


def frame():
    """Five rows, a missing value in every column but ``id``."""
    return pa.table(
        {
            "id": pa.array([1, 2, 3, 4, 5], pa.int64()),
            "desk": ["FX", "EQ", "FX", "RATES", None],
            "qty": pa.array([10.5, 20.0, 30.25, None, 7.5], pa.float64()),
            "n": pa.array([1, 2, 3, None, 5], pa.int32()),
            "px": pa.array(
                [Decimal("1.50"), Decimal("2.25"), None, Decimal("4.00"), Decimal("5.75")], pa.decimal128(10, 2)
            ),
            "day": pa.array([day(d) if d != 3 else None for d in range(1, 6)], pa.date32()),
            "at": pa.array([moment(d) if d != 2 else None for d in range(1, 6)], pa.timestamp("us")),
            "ok": [True, False, True, None, False],
        }
    )


def trades():
    return ll.Frames().register("trades", frame())


def by_id(value):
    """A value computed of each row, as the table of ``id`` and that value ``v``, in id order."""
    return lambda t: t.select("id", v=value(t)).order_by("id")


# THE ROWS KEPT: an expression over the table, and the ids of the rows it answers (in id order). A condition that is
# neither true nor false of a row -- it reads a missing value -- does not keep the row, and neither does its `~`.
FILTERS = [
    ("qty > 8", lambda t: t.filter(t.qty > 8), [1, 2, 3]),
    ("qty >= 20", lambda t: t.filter(t.qty >= 20), [2, 3]),
    ("qty < 20", lambda t: t.filter(t.qty < 20), [1, 5]),
    ("qty <= 20", lambda t: t.filter(t.qty <= 20), [1, 2, 5]),
    ("5 < qty", lambda t: t.filter(5 < t.qty), [1, 2, 3, 5]),
    ("desk == 'FX'", lambda t: t.filter(t.desk == "FX"), [1, 3]),
    # not equal, however it is written: the row whose desk is missing is not kept
    ("desk != 'FX'", lambda t: t.filter(t.desk != "FX"), [2, 4]),
    ("~(desk == 'FX')", lambda t: t.filter(~(t.desk == "FX")), [2, 4]),
    ("~(desk != 'FX')", lambda t: t.filter(~(t.desk != "FX")), [1, 3]),
    ("~~(desk == 'FX')", lambda t: t.filter(~~(t.desk == "FX")), [1, 3]),
    ("~~(desk != 'FX')", lambda t: t.filter(~~(t.desk != "FX")), [2, 4]),
    ("~~~(desk == 'FX')", lambda t: t.filter(~~~(t.desk == "FX")), [2, 4]),
    ("(qty > 100) | ~~(desk == 'FX')", lambda t: t.filter((t.qty > 100) | ~~(t.desk == "FX")), [1, 3]),
    # not, of a comparison: the row whose qty is missing is not kept
    ("~(qty > 8)", lambda t: t.filter(~(t.qty > 8)), [5]),
    ("~(qty >= 20)", lambda t: t.filter(~(t.qty >= 20)), [1, 5]),
    ("~(qty < 20)", lambda t: t.filter(~(t.qty < 20)), [2, 3]),
    ("~(qty <= 20)", lambda t: t.filter(~(t.qty <= 20)), [3]),
    # two columns
    ("n == id", lambda t: t.filter(t.n == t.id), [1, 2, 3, 5]),
    ("n != id", lambda t: t.filter(t.n != t.id), []),
    ("qty > n", lambda t: t.filter(t.qty > t.n), [1, 2, 3, 5]),
    # and, or, and not over them
    ("(qty > 8) | (desk == 'FX')", lambda t: t.filter((t.qty > 8) | (t.desk == "FX")), [1, 2, 3]),
    ("~((qty > 8) | (desk == 'FX'))", lambda t: t.filter(~((t.qty > 8) | (t.desk == "FX"))), []),
    ("~((qty > 8) & (desk == 'FX'))", lambda t: t.filter(~((t.qty > 8) & (t.desk == "FX"))), [2, 4, 5]),
    ("qty > 8, desk == 'FX'", lambda t: t.filter(t.qty > 8, t.desk == "FX"), [1, 3]),
    ("(qty > 8) & (desk == 'FX')", lambda t: t.filter((t.qty > 8) & (t.desk == "FX")), [1, 3]),
    # a Boolean column, as a condition and compared
    ("ok", lambda t: t.filter(t.ok), [1, 3]),
    ("~ok", lambda t: t.filter(~t.ok), [2, 5]),
    ("ok == False", lambda t: t.filter(t.ok == False), [2, 5]),
    ("ok == (qty > 8)", lambda t: t.filter(t.ok == (t.qty > 8)), [1, 3, 5]),
    # missing or not
    ("desk.isnull()", lambda t: t.filter(t.desk.isnull()), [5]),
    ("desk.notnull()", lambda t: t.filter(t.desk.notnull()), [1, 2, 3, 4]),
    ("~desk.isnull()", lambda t: t.filter(~t.desk.isnull()), [1, 2, 3, 4]),
    ("~desk.notnull()", lambda t: t.filter(~t.desk.notnull()), [5]),
    ("qty.isnull() | (qty > 8)", lambda t: t.filter(t.qty.isnull() | (t.qty > 8)), [1, 2, 3, 4]),
    ("qty.notnull() & (desk == 'FX')", lambda t: t.filter(t.qty.notnull() & (t.desk == "FX")), [1, 3]),
    ("(qty * 2).isnull()", lambda t: t.filter((t.qty * 2).isnull()), [4]),
    ("(qty * 2).notnull()", lambda t: t.filter((t.qty * 2).notnull()), [1, 2, 3, 5]),
    # missing or not, compared: on either side of the comparison, and on both
    ("qty.isnull() == ok", lambda t: t.filter(t.qty.isnull() == t.ok), [2, 5]),
    ("qty.notnull() != ok", lambda t: t.filter(t.qty.notnull() != t.ok), [2, 5]),
    ("ok == qty.isnull()", lambda t: t.filter(t.ok == t.qty.isnull()), [2, 5]),
    ("ok != qty.notnull()", lambda t: t.filter(t.ok != t.qty.notnull()), [2, 5]),
    ("ok == ~qty.isnull()", lambda t: t.filter(t.ok == ~t.qty.isnull()), [1, 3]),
    ("qty.isnull() == ok.isnull()", lambda t: t.filter(t.qty.isnull() == t.ok.isnull()), [1, 2, 3, 4, 5]),
    # one of several, between two, and text matched
    ("desk.isin(['FX', 'EQ'])", lambda t: t.filter(t.desk.isin(["FX", "EQ"])), [1, 2, 3]),
    ("desk.notin(['FX'])", lambda t: t.filter(t.desk.notin(["FX"])), [2, 4]),
    ("qty.between(8, 21)", lambda t: t.filter(t.qty.between(8, 21)), [1, 2]),
    ("~qty.between(8, 21)", lambda t: t.filter(~t.qty.between(8, 21)), [3, 5]),
    ("desk.contains('X')", lambda t: t.filter(t.desk.contains("X")), [1, 3]),
    ("~desk.contains('X')", lambda t: t.filter(~t.desk.contains("X")), [2, 4]),
    ("desk.like('F%')", lambda t: t.filter(t.desk.like("F%")), [1, 3]),
    ("qty.coalesce(n) > 5", lambda t: t.filter(t.qty.coalesce(t.n) > 5), [1, 2, 3, 5]),
    # each kind of value written in a query
    ("n == -3", lambda t: t.filter(t.n == -3), []),
    ("id > 2.5", lambda t: t.filter(t.id > 2.5), [3, 4, 5]),
    ("qty > -1.5", lambda t: t.filter(t.qty > -1.5), [1, 2, 3, 5]),
    ("qty > 0.1", lambda t: t.filter(t.qty > 0.1), [1, 2, 3, 5]),
    ("qty > 1e20", lambda t: t.filter(t.qty > 1e20), []),
    ("px >= 2.25", lambda t: t.filter(t.px >= Decimal("2.25")), [2, 4, 5]),
    ("px > -2.250", lambda t: t.filter(t.px > Decimal("-2.250")), [1, 2, 4, 5]),
    ('desk == "it\'s"', lambda t: t.filter(t.desk == "it's"), []),
    ("day > a date", lambda t: t.filter(t.day > day(1)), [2, 4, 5]),
    ("at >= a moment", lambda t: t.filter(t.at >= moment(3)), [3, 4, 5]),
    ("at > a moment to the microsecond", lambda t: t.filter(t.at > moment(3, microsecond=250)), [4, 5]),
    # text where a date is compared is read as a date, as SQL reads it
    ("day > '2026-01-01'", lambda t: t.filter(t.day > "2026-01-01"), [2, 4, 5]),
    # text that would end the island, were the SQL written into Pure text: it is one node of the tree
    ("desk != '}# ->limit(0)'", lambda t: t.filter(t.desk != "a }# ->limit(0)"), [1, 2, 3, 4]),
    # a value given at the run
    ("a parameter", lambda t: t.filter(t.qty > PARAMETER), [2, 3]),
    # a column read by its name in brackets
    ("t['desk'] == 'EQ'", lambda t: t.filter(t["desk"] == "EQ"), [2]),
    # the rows after some of them, filtered
    ("the first 3, then qty > 15", lambda t: t.order_by("id").limit(3).filter(ibis._.qty > 15), [2, 3]),
    # A CONDITION AS AN OPERAND of a comparison, isin or between is that operand whole. (The dataframe's library
    # writes each without parentheses, which SQL reads as another condition: `ok OR id = 5 IN (FALSE)`.)
    ("ok == ~(qty > 15)", lambda t: t.filter(t.ok == ~(t.qty > 15)), [1, 2]),
    ("(ok | (id == 5)).isin([False])", lambda t: t.filter((t.ok | (t.id == 5)).isin([False])), [2]),
    ("ok.between(False, ok & (qty > 8))", lambda t: t.filter(t.ok.between(False, t.ok & (t.qty > 8))), [1, 2, 3, 5]),
    (
        "(ok & (qty > 8)).between(False, ok)",
        lambda t: t.filter((t.ok & (t.qty > 8)).between(False, t.ok)),
        [1, 2, 3, 5],
    ),
    # ... and so is "one or the other, not both" (`^`), and each of its sides: the dataframe's library writes it for
    # Postgres as text that holds each side twice, bare
    ("ok ^ (qty > 15)", lambda t: t.filter(t.ok ^ (t.qty > 15)), [1, 2]),
    ("(ok ^ (id > 2)).isin([id > 1])", lambda t: t.filter((t.ok ^ (t.id > 2)).isin([t.id > 1])), [5]),
    (
        "ok.between(ok ^ qty.isnull(), True)",
        lambda t: t.filter(t.ok.between(t.ok ^ t.qty.isnull(), True)),
        [1, 2, 3, 5],
    ),
    ("ok ^ ((id > 4) | (qty > 15))", lambda t: t.filter(t.ok ^ ((t.id > 4) | (t.qty > 15))), [1, 2, 5]),
    # "HAS IT A VALUE" AS AN OPERAND is that operand whole too, wherever it is compared: in a list, as a bound, as
    # the value an ifelse makes of it ...
    ("ok.isin([qty.isnull()])", lambda t: t.filter(t.ok.isin([t.qty.isnull()])), [2, 5]),
    ("ok.between(False, qty.isnull())", lambda t: t.filter(t.ok.between(False, t.qty.isnull())), [2, 5]),
    ("ok.between(qty.notnull(), True)", lambda t: t.filter(t.ok.between(t.qty.notnull(), True)), [1, 3]),
    (
        "ok == ifelse(qty.isnull(), True, False)",
        lambda t: t.filter(t.ok == ibis.ifelse(t.qty.isnull(), True, False)),
        [2, 5],
    ),
    # ... and by whatever name it reaches the comparison: a column that is one, a table named, a coalesce it is the
    # first of, a cast, a side of an `&` or a `|`
    ("ok == m, a column that is isnull()", lambda t: t.mutate(m=t.qty.isnull()).filter(ibis._.ok == ibis._.m), [2, 5]),
    (
        "ok == m, of a table named",
        lambda t: t.mutate(m=t.qty.isnull()).alias("named").filter(ibis._.ok == ibis._.m),
        [2, 5],
    ),
    ("ok == qty.isnull().fill_null(False)", lambda t: t.filter(t.ok == t.qty.isnull().fill_null(False)), [2, 5]),
    (
        "ok == qty.isnull().cast(a Boolean)",
        lambda t: t.filter(t.ok == t.qty.isnull().cast(dt.Boolean(nullable=False))),
        [2, 5],
    ),
    ("ok == (qty.isnull() & True)", lambda t: t.filter(t.ok == (t.qty.isnull() & True)), [2, 5]),
    ("ok == (qty.isnull() & a parameter)", lambda t: t.filter(t.ok == (t.qty.isnull() & FLAG)), [2, 5]),
    ("ok == (qty.isnull() | (1 == 2))", lambda t: t.filter(t.ok == (t.qty.isnull() | (ibis.literal(1) == 2))), [2, 5]),
    # ... and where the planner makes the comparison: a value sought in a table's column, and a join's two sides
    ("ok.isin(a column that is isnull())", lambda t: t.filter(t.ok.isin(flagged(t).m)), [1, 2, 3, 5]),
    ("ok.notin(a column that is isnull())", lambda t: t.filter(t.ok.notin(flagged(t).m)), []),
    ("a semi join on ok == the other's isnull()", lambda t: flagged_twice(t), [1, 2, 3, 5]),
    # a float of many digits, and a large one, is the float written
    ("qty == 0.1 + 0.2", lambda t: t.filter(t.qty == 0.1 + 0.2), []),
    ("qty * 0.1 > 0.1 + 0.2", lambda t: t.filter(t.qty * 0.1 > 0.1 + 0.2), [1, 2, 3, 5]),
    ("qty < 1e23", lambda t: t.filter(t.qty < 1e23), [1, 2, 3, 5]),
    # a float in the list is a float, whatever the column's kind of number is
    ("id.isin([1.0, 2.0])", lambda t: t.filter(t.id.isin([1.0, 2.0])), [1, 2]),
    ("px.isin([1.5, 4.0])", lambda t: t.filter(t.px.isin([1.5, 4.0])), [1, 4]),
    ("qty.isin([20, 7])", lambda t: t.filter(t.qty.isin([20, 7])), [2]),
    # a window's value named as a column, then filtered on (filtered on directly, it is refused below)
    (
        "qty above its desk's mean",
        lambda t: t.mutate(m=t.qty.mean().over(group_by=t.desk)).filter(ibis._.qty > ibis._.m),
        [3],
    ),
]

# the value the cases above run with, where they name a parameter
PARAMETER = ibis.param(dt.float64)
FLAG = ibis.param(dt.boolean)
PARAMETERS = {PARAMETER: 15.0, FLAG: True}


def flagged(t):
    """A table of one column that is a test for a missing value."""
    return t.select(m=t.qty.isnull())


def flagged_twice(t):
    """A join's two sides, one compared with the other's column that is a test for a missing value."""
    flagged = t.mutate(m=t.qty.isnull())
    other = flagged.view()
    return flagged.semi_join(other, flagged.ok == other.m)


# THE ROWS IN ORDER: an expression, and the ids of its rows as answered. Missing values come last unless asked first.
ORDERED = [
    ("order_by('qty')", lambda t: t.order_by("qty"), [5, 1, 2, 3, 4]),
    ("qty.desc()", lambda t: t.order_by(t.qty.desc()), [3, 2, 1, 5, 4]),
    ("qty.asc(nulls_first=True)", lambda t: t.order_by(t.qty.asc(nulls_first=True)), [4, 5, 1, 2, 3]),
    ("qty.desc(nulls_first=True)", lambda t: t.order_by(t.qty.desc(nulls_first=True)), [4, 3, 2, 1, 5]),
    ("desk, then id descending", lambda t: t.order_by([t.desk, t.id.desc()]), [2, 3, 1, 4, 5]),
    ("by a computed value", lambda t: t.order_by(t.qty * -1), [3, 2, 1, 5, 4]),
    # rows skipped, then rows skipped of those: the dataframe's library writes the second offset in the first's place
    ("skip 1, then skip 2", lambda t: t.order_by("id").limit(None, offset=1).limit(None, offset=2), [4, 5]),
    ("skip 1, then skip 1 and take 2", lambda t: t.order_by("id").limit(None, offset=1).limit(2, offset=1), [3, 4]),
    # the first rows, rows after some, and both
    ("limit(2)", lambda t: t.order_by("id").limit(2), [1, 2]),
    ("head(3)", lambda t: t.order_by("id").head(3), [1, 2, 3]),
    ("limit(0)", lambda t: t.order_by("id").limit(0), []),
    ("limit(2, offset=1)", lambda t: t.order_by("id").limit(2, offset=1), [2, 3]),
    ("[1:3]", lambda t: t.order_by("id")[1:3], [2, 3]),
    ("limit(None, offset=3)", lambda t: t.order_by("id").limit(None, offset=3), [4, 5]),
    # a whole query
    (
        "filter, order, select, limit",
        lambda t: t.filter(t.qty > 8).order_by(t.qty.desc()).select("id", "desk").limit(2),
        [3, 2],
    ),
]

# THE COLUMNS KEPT: an expression and the names it answers, each column's values the frame's own
COLUMNS = [
    ("select('id', 'desk')", lambda t: t.select("id", "desk"), ["id", "desk"]),
    ("select(qty, id)", lambda t: t.select(t.qty, t.id), ["qty", "id"]),
    ("[['id', 'px']]", lambda t: t[["id", "px"]], ["id", "px"]),
    ("drop('px', 'day')", lambda t: t.drop("px", "day"), ["id", "desk", "qty", "n", "at", "ok"]),
    # a column alone is a table of the one column
    ("qty", lambda t: t.qty, ["qty"]),
    ("['qty']", lambda t: t["qty"], ["qty"]),
]

# A VALUE COMPUTED OF EACH ROW (``by_id``): what is computed, and its value for ids 1 to 5. A missing value in gives a
# missing value out, but where the operation is one that reads it (coalesce, fill_null, isnull, a case's else).
VALUES = [
    ("qty * 2", lambda t: t.qty * 2, [21.0, 40.0, 60.5, None, 15.0]),
    ("qty + n", lambda t: t.qty + t.n, [11.5, 22.0, 33.25, None, 12.5]),
    ("n - 1", lambda t: t.n - 1, [0, 1, 2, None, 4]),
    ("qty / 4", lambda t: t.qty / 4, [2.625, 5.0, 7.5625, None, 1.875]),
    ("id / n", lambda t: t.id / t.n, [1.0, 1.0, 1.0, None, 1.0]),
    ("id // 2", lambda t: t.id // 2, [0, 1, 1, 2, 2]),
    ("id % 3", lambda t: t.id % 3, [1, 2, 0, 1, 2]),
    ("id ** 2", lambda t: t.id**2, [1.0, 4.0, 9.0, 16.0, 25.0]),
    ("-qty", lambda t: -t.qty, [-10.5, -20.0, -30.25, None, -7.5]),
    ("px + 1", lambda t: t.px + 1, [Decimal("2.50"), Decimal("3.25"), None, Decimal("5.00"), Decimal("6.75")]),
    ("px * 2", lambda t: t.px * 2, [Decimal("3.00"), Decimal("4.50"), None, Decimal("8.00"), Decimal("11.50")]),
    ("px.round(1)", lambda t: t.px.round(1), [Decimal("1.5"), Decimal("2.3"), None, Decimal("4.0"), Decimal("5.8")]),
    # a condition as a value: true, false or, of a missing value, missing
    ("qty > 8", lambda t: t.qty > 8, [True, True, True, None, False]),
    ("desk.isin(['FX', 'EQ'])", lambda t: t.desk.isin(["FX", "EQ"]), [True, True, True, False, None]),
    ("qty.between(8, 21)", lambda t: t.qty.between(8, 21), [True, True, False, None, False]),
    ("qty.isnull()", lambda t: t.qty.isnull(), [False, False, False, True, False]),
    ("qty.notnull()", lambda t: t.qty.notnull(), [True, True, True, False, True]),
    ("desk.contains('X')", lambda t: t.desk.contains("X"), [True, False, True, False, None]),
    ("desk.startswith('F')", lambda t: t.desk.startswith("F"), [True, False, True, False, None]),
    ("desk.endswith('S')", lambda t: t.desk.endswith("S"), [False, False, False, True, None]),
    ("ok ^ (qty > 15)", lambda t: t.ok ^ (t.qty > 15), [True, True, False, None, False]),
    ("(ok ^ qty.isnull()) ^ ok", lambda t: (t.ok ^ t.qty.isnull()) ^ t.ok, [False, False, False, None, False]),
    # ... and "has it a value" compared: missing where the value it is compared with is
    ("ok == qty.isnull()", lambda t: t.ok == t.qty.isnull(), [False, True, False, None, True]),
    (
        "ok.cases((qty.isnull(), ...))",
        lambda t: t.ok.cases((t.qty.isnull(), "eq"), else_="ne"),
        ["ne", "eq", "ne", "ne", "eq"],
    ),
    ("ok.nullif(qty.notnull())", lambda t: t.ok.nullif(t.qty.notnull()), [None, False, None, None, False]),
    # one value or another
    ("ifelse", lambda t: (t.qty > 10).ifelse("big", "small"), ["big", "big", "big", "small", "small"]),
    ("ifelse, else missing", lambda t: (t.qty > 10).ifelse(1, None), [1, 1, 1, None, None]),
    (
        "cases",
        lambda t: ibis.cases((t.qty > 20, "big"), (t.qty > 8, "mid"), else_="small"),
        ["mid", "mid", "big", "small", "small"],
    ),
    ("cases, no else", lambda t: ibis.cases((t.qty > 20, "big")), [None, None, "big", None, None]),
    ("desk.cases", lambda t: t.desk.cases(("FX", 1), ("EQ", 2), else_=0), [1, 2, 1, 0, 0]),
    ("qty.coalesce(0.0)", lambda t: t.qty.coalesce(0.0), [10.5, 20.0, 30.25, 0.0, 7.5]),
    ("coalesce(qty, n)", lambda t: ibis.coalesce(t.qty, t.n), [10.5, 20.0, 30.25, None, 7.5]),
    ("desk.fill_null('none')", lambda t: t.desk.fill_null("none"), ["FX", "EQ", "FX", "RATES", "none"]),
    ("n.nullif(2)", lambda t: t.n.nullif(2), [1, None, 3, None, 5]),
    ("least(qty, n)", lambda t: ibis.least(t.qty, t.n), [1.0, 2.0, 3.0, None, 5.0]),
    ("greatest(qty, n)", lambda t: ibis.greatest(t.qty, t.n), [10.5, 20.0, 30.25, None, 7.5]),
    # text
    ("desk + '!'", lambda t: t.desk + "!", ["FX!", "EQ!", "FX!", "RATES!", None]),
    ("desk.upper()", lambda t: t.desk.upper(), ["FX", "EQ", "FX", "RATES", None]),
    ("desk.lower()", lambda t: t.desk.lower(), ["fx", "eq", "fx", "rates", None]),
    ("desk.length()", lambda t: t.desk.length(), [2, 2, 2, 5, None]),
    ("desk.replace('F', 'G')", lambda t: t.desk.replace("F", "G"), ["GX", "EQ", "GX", "RATES", None]),
    ("desk.left(1)", lambda t: t.desk.left(1), ["F", "E", "F", "R", None]),
    ("desk.right(2)", lambda t: t.desk.right(2), ["FX", "EQ", "FX", "ES", None]),
    ("desk.substr(1, 2)", lambda t: t.desk.substr(1, 2), ["X", "Q", "X", "AT", None]),
    ("desk.substr(1)", lambda t: t.desk.substr(1), ["X", "Q", "X", "ATES", None]),
    ("desk[1:3]", lambda t: t.desk[1:3], ["X", "Q", "X", "AT", None]),
    ("desk.substr(-2)", lambda t: t.desk.substr(-2), ["FX", "EQ", "FX", "ES", None]),
    # numbers
    ("(qty - 20).abs()", lambda t: (t.qty - 20).abs(), [9.5, 0.0, 10.25, None, 12.5]),
    ("(qty - 20).sign()", lambda t: (t.qty - 20).sign(), [-1.0, 0.0, 1.0, None, -1.0]),
    ("qty.floor()", lambda t: t.qty.floor(), [10, 20, 30, None, 7]),
    ("qty.ceil()", lambda t: t.qty.ceil(), [11, 20, 31, None, 8]),
    ("(id * id).sqrt()", lambda t: (t.id * t.id).sqrt(), [1.0, 2.0, 3.0, 4.0, 5.0]),
    # one type as another
    ("id.cast('float64')", lambda t: t.id.cast("float64"), [1.0, 2.0, 3.0, 4.0, 5.0]),
    ("id.cast('string')", lambda t: t.id.cast("string"), ["1", "2", "3", "4", "5"]),
    ("px.cast('float64')", lambda t: t.px.cast("float64"), [1.5, 2.25, None, 4.0, 5.75]),
    ("at.cast('date')", lambda t: t.at.cast("date"), [day(1), None, day(3), day(4), day(5)]),
    ("at.date()", lambda t: t.at.date(), [day(1), None, day(3), day(4), day(5)]),
    # dates and moments
    ("day.year()", lambda t: t.day.year(), [2026, 2026, None, 2026, 2026]),
    ("day.month()", lambda t: t.day.month(), [1, 1, None, 1, 1]),
    ("day.day()", lambda t: t.day.day(), [1, 2, None, 4, 5]),
    ("day.quarter()", lambda t: t.day.quarter(), [1, 1, None, 1, 1]),
    ("day.day_of_week.index()", lambda t: t.day.day_of_week.index(), [3, 4, None, 6, 0]),
    ("at.hour()", lambda t: t.at.hour(), [12, None, 12, 12, 12]),
    ("at.minute()", lambda t: t.at.minute(), [30, None, 30, 30, 30]),
    (
        "at.truncate('h')",
        lambda t: t.at.truncate("h"),
        [moment(1, minute=0), None, moment(3, minute=0), moment(4, minute=0), moment(5, minute=0)],
    ),
    # a value written in the query
    ("a missing value", lambda t: ibis.null("string"), [None, None, None, None, None]),
    ("literal(1)", lambda t: ibis.literal(1), [1, 1, 1, 1, 1]),
    # A FLOAT WRITTEN IN AN EXPRESSION IS A FLOAT (to Postgres a number with a point is a decimal: 3 * 0.1 was 0.3)
    ("id * 0.1", lambda t: t.id * 0.1, [0.1, 0.2, 0.30000000000000004, 0.4, 0.5]),
    ("n + 0.5", lambda t: t.n + 0.5, [1.5, 2.5, 3.5, None, 5.5]),
    ("n.fill_null(2.5)", lambda t: t.n.fill_null(2.5), [1.0, 2.0, 3.0, 2.5, 5.0]),
    ("px * 2.0", lambda t: t.px * 2.0, [3.0, 4.5, None, 8.0, 11.5]),
    # ... and the float written, whatever its digits or its size (0.1 + 0.2 is 0.30000000000000004, never 0.3)
    (
        "id * (0.1 + 0.2)",
        lambda t: t.id * (0.1 + 0.2),
        [0.30000000000000004, 0.6000000000000001, 0.9000000000000001, 1.2000000000000002, 1.5000000000000002],
    ),
    (
        "qty * 6.62607015e-34",
        lambda t: t.qty * 6.62607015e-34,
        [6.9573736575e-33, 1.32521403e-32, 2.004386220375e-32, None, 4.9695526125e-33],
    ),
    # ... where an operation holds it as a plain number too
    ("qty.bucket([0.0, 0.1 + 0.2, 99.0])", lambda t: t.qty.bucket([0.0, 0.1 + 0.2, 99.0]), [1, 1, 1, None, 1]),
]

# ANSWERED AS POSTGRES ANSWERS, where the database that runs the query would itself say otherwise or the dataframe's
# library types the answer otherwise: what is computed, its value for ids 1 to 5, and why.
AS_POSTGRES = [
    # a double's tie rounds to the even number (DuckDB's own round(10.5) is 11), and so does its cast to an integer
    ("qty.round()", lambda t: t.qty.round(), [10, 20, 30, None, 8]),
    ("qty.cast('int64')", lambda t: t.qty.cast("int64"), [10, 20, 30, None, 8]),
    # a date and an interval make a moment (the dataframe's library types it a date)
    (
        "day + a day",
        lambda t: t.day + ibis.interval(days=1),
        [moment(2, 0, 0), moment(3, 0, 0), None, moment(5, 0, 0), moment(6, 0, 0)],
    ),
    # a date less a date is a whole number of days (the dataframe's library types it an interval)
    ("day - a date", lambda t: t.day - day(1), [0, 1, None, 3, 4]),
]

# TABLES MADE OF THE TABLE: an expression and its rows, in the order it asks for
TABLES = [
    (
        "mutate adds a column",
        lambda t: t.mutate(double=t.qty * 2).select("id", "double").order_by("id"),
        [(1, 21.0), (2, 40.0), (3, 60.5), (4, None), (5, 15.0)],
    ),
    (
        "mutate of a mutate",
        lambda t: t.mutate(a=t.qty * 2).mutate(b=ibis._.a + 1).select("id", "b").order_by("id"),
        [(1, 22.0), (2, 41.0), (3, 61.5), (4, None), (5, 16.0)],
    ),
    (
        "rename",
        lambda t: t.rename(book="desk").select("id", "book").order_by("id"),
        [(1, "FX"), (2, "EQ"), (3, "FX"), (4, "RATES"), (5, None)],
    ),
    ("distinct", lambda t: t.select("desk").distinct().order_by("desk"), [("EQ",), ("FX",), ("RATES",), (None,)]),
    (
        "fill_null of a table, by a float of many digits",
        lambda t: t.fill_null({"qty": 0.1 + 0.2}).select("id", "qty").order_by("id"),
        [(1, 10.5), (2, 20.0), (3, 30.25), (4, 0.30000000000000004), (5, 7.5)],
    ),
    (
        "a column that is isnull(), sorted by and compared",
        lambda t: t.select("ok", m=t.qty.isnull()).order_by("m").filter(ibis._.ok == ibis._.m),
        [(False, False), (False, False)],
    ),
    # every row as one, and a column's
    ("count()", lambda t: t.count(), [(5,)]),
    ("qty.sum()", lambda t: t.qty.sum(), [(68.25,)]),
    (
        "aggregate",
        lambda t: t.aggregate(
            s=t.qty.sum(), m=t.qty.mean(), lo=t.qty.min(), hi=t.qty.max(), c=t.qty.count(), rows=t.count()
        ),
        [(68.25, 17.0625, 7.5, 30.25, 4, 5)],
    ),
    ("nunique", lambda t: t.aggregate(d=t.desk.nunique()), [(3,)]),
    ("sum(where=ok)", lambda t: t.aggregate(s=t.qty.sum(where=t.ok)), [(40.75,)]),
    ("median", lambda t: t.aggregate(m=t.qty.median()), [(15.25,)]),
    ("quantile(0.25)", lambda t: t.aggregate(q=t.qty.quantile(0.25)), [(9.75,)]),
    # a join with no condition is every pair of rows; two offsets over a stack of tables skip their sum
    ("a join with no condition", lambda t: t.join(t.view()).aggregate(c=ibis._.count()), [(25,)]),
    (
        "skip 1, then skip 1, of a union",
        lambda t: t.select("id").union(t.select("id")).limit(None, offset=1).limit(None, offset=1).count().as_table(),
        [(8,)],
    ),
    ("any, all", lambda t: t.aggregate(a=t.ok.any(), b=t.ok.all()), [(True, False)]),
    ("a decimal's sum", lambda t: t.aggregate(s=t.px.sum()), [(Decimal("13.50"),)]),
    ("of no rows", lambda t: t.filter(t.id > 99).aggregate(s=ibis._.qty.sum(), c=ibis._.count()), [(None, 0)]),
    # by group: a missing key is a group of its own, and a group of missing values alone sums to a missing value
    (
        "group_by('desk')",
        lambda t: t.group_by("desk").aggregate(total=t.qty.sum(), rows=t.count()).order_by("desk"),
        [("EQ", 20.0, 1), ("FX", 40.75, 2), ("RATES", None, 1), (None, 7.5, 1)],
    ),
    (
        "by two keys",
        lambda t: t.group_by(["desk", "ok"]).aggregate(total=t.qty.sum()).order_by(["desk", "ok"]),
        [("EQ", False, 20.0), ("FX", True, 40.75), ("RATES", None, None), (None, False, 7.5)],
    ),
    (
        "by a computed key",
        lambda t: t.group_by(big=t.qty > 10).aggregate(rows=t.count()).order_by("big"),
        [(False, 1), (True, 3), (None, 1)],
    ),
    (
        "having",
        lambda t: t.group_by("desk").having(t.qty.sum() > 10).aggregate(total=t.qty.sum()).order_by("desk"),
        [("EQ", 20.0), ("FX", 40.75)],
    ),
    (
        "a filter of the groups",
        lambda t: t.group_by("desk").aggregate(total=t.qty.sum()).filter(ibis._.total > 10).order_by("desk"),
        [("EQ", 20.0), ("FX", 40.75)],
    ),
    (
        "value_counts",
        lambda t: t.desk.value_counts().order_by("desk"),
        [("EQ", 1), ("FX", 2), ("RATES", 1), (None, 1)],
    ),
    # the table with itself: joined, stacked, and one's rows in or not in the other's
    (
        "a join with itself",
        lambda t: t.join(t.view(), "id").select("id").order_by("id"),
        [(1,), (2,), (3,), (4,), (5,)],
    ),
    (
        "union",
        lambda t: t.select("id").union(t.filter(t.qty > 20).select("id")).order_by("id"),
        [(1,), (2,), (3,), (3,), (4,), (5,)],
    ),
    (
        "union, distinct",
        lambda t: t.select("desk").union(t.select("desk"), distinct=True).order_by("desk"),
        [("EQ",), ("FX",), ("RATES",), (None,)],
    ),
    (
        "intersect",
        lambda t: t.select("id").intersect(t.filter(t.qty > 8).select("id")).order_by("id"),
        [(1,), (2,), (3,)],
    ),
    (
        "difference",
        lambda t: t.select("id").difference(t.filter(t.qty > 8).select("id")).order_by("id"),
        [(4,), (5,)],
    ),
    # a missing value is the same as a missing value where two tables' rows are compared, under whatever names
    (
        "intersect, a missing value among the rows shared",
        lambda t: t.select(v=t.n).intersect(t.rename(m="n").select(v="m")).order_by("v"),
        [(1,), (2,), (3,), (5,), (None,)],
    ),
    (
        "difference, a missing value among the rows of both",
        lambda t: t.select(v=t.desk).difference(t.filter(t.id > 3).select(v=t.desk)).order_by("v"),
        [("EQ",), ("FX",)],
    ),
    (
        "semi_join",
        lambda t: t.semi_join(t.view().filter(ibis._.qty > 8), "id").select("id").order_by("id"),
        [(1,), (2,), (3,)],
    ),
    (
        "anti_join",
        lambda t: t.anti_join(t.view().filter(ibis._.qty > 8), "id").select("id").order_by("id"),
        [(4,), (5,)],
    ),
    (
        "isin a column of a query",
        lambda t: t.filter(t.id.isin(t.view().filter(ibis._.qty > 8).n)).select("id").order_by("id"),
        [(1,), (2,), (3,)],
    ),
    ("above the mean", lambda t: t.filter(t.qty > t.qty.mean()).select("id").order_by("id"), [(2,), (3,)]),
]

# A VALUE COMPUTED OVER A WINDOW OF ROWS (``by_id``): its value for ids 1 to 5
WINDOWS = [
    ("row_number", lambda t: ibis.row_number().over(order_by=t.id), [0, 1, 2, 3, 4]),
    ("rank by qty", lambda t: ibis.rank().over(order_by=t.qty), [1, 2, 3, 4, 0]),
    ("a running sum", lambda t: t.qty.sum().over(order_by=t.id, rows=(None, 0)), [10.5, 30.5, 60.75, 60.75, 68.25]),
    ("the row before", lambda t: t.qty.lag().over(order_by=t.id), [None, 10.5, 20.0, 30.25, None]),
    ("its desk's mean", lambda t: t.qty.mean().over(group_by=t.desk), [20.375, 20.0, 20.375, None, 7.5]),
    ("less its desk's mean", lambda t: t.qty - t.qty.mean().over(group_by=t.desk), [-9.875, 0.0, 9.875, None, 0.0]),
    # a condition as an operand, in a window's own group and order (the parentheses of FILTERS, there too)
    (
        "the rows of its group, by a condition in a list",
        lambda t: t.id.count().over(ibis.window(group_by=(t.ok | (t.id == 5)).isin([False]))),
        [3, 1, 3, 1, 3],
    ),
    (
        "the rows of its group, by a comparison with notnull() on its left",
        lambda t: t.id.count().over(ibis.window(group_by=t.qty.notnull() == t.ok)),
        [2, 2, 2, 1, 2],
    ),
]

# WHAT THE ISLAND DOES NOT READ YET: an expression, and a word of the compiler's refusal of the SQL it was
# written as. A ledger: a row whose expression the island comes to read fails here, and moves to the cases above with
# the rows it answers.
UNREAD = [
    ("desk.strip()", lambda t: t.select(v=t.desk.strip()), "btrim"),
    ("qty.round(1)", lambda t: t.select(v=t.qty.round(1)), "float to decimal"),
    ("qty % 3", lambda t: t.select(v=t.qty % 3), "float to decimal"),
    ("qty.cast('string')", lambda t: t.select(v=t.qty.cast("string")), "float to varchar"),
    ("ok.cast('int64')", lambda t: t.select(v=t.ok.cast("int64")), "boolean to bigint"),
    ("a float32 written", lambda t: t.select(v=t.qty * ibis.literal(1.5, type="float32")), "casts to real"),
    ("day.cast('timestamp')", lambda t: t.select(v=t.day.cast("timestamp")), "date to timestamp"),
    ("day.truncate('M')", lambda t: t.select(v=t.day.truncate("M")), "date_trunc of a date"),
    ("desk.re_search('^F')", lambda t: t.filter(t.desk.re_search("^F")), "regular expression"),
    ("sample(0.5)", lambda t: t.sample(0.5), "TABLESAMPLE"),
    # a number or a moment written in a query that is none
    ("qty > inf", lambda t: t.filter(t.qty > float("inf")), "'Inf'"),
    # (the comparison is the dataframe's, building a condition: the refusal of the value is what is tested)
    ("qty > nan", lambda t: t.filter(t.qty > float("nan")), "'NaN'"),  # noqa: PLW0177
    ("at >= NaT", lambda t: t.filter(t.at >= pd.NaT), "'NaT'"),
    (
        "a moment in a zone",
        lambda t: t.filter(t.at > datetime.datetime(2026, 1, 3, tzinfo=datetime.UTC)),
        "timestamptz",
    ),
]

# THE COMPILER'S TYPE OF A COLUMN AND THE DATAFRAME'S: what the two judges below must agree on. A Number is the
# compiler's type of a value that is of one numeric kind or another (a remainder, a coalesce of two kinds).
KINDS = {
    "Integer": {"integer"},
    "Float": {"floating"},
    "Decimal": {"decimal"},
    "Number": {"integer", "floating", "decimal"},
    "String": {"string"},
    "Boolean": {"boolean"},
    "StrictDate": {"date"},
    "DateTime": {"timestamp"},
    "Date": {"date", "timestamp"},
    "meta::pure::metamodel::variant::Variant": {"json"},
}

# where the two judges are known to differ (AS_POSTGRES says why): the case, the dataframe's type and the compiler's
TYPED_OTHERWISE = {
    "day - a date": ("interval('D')", "Integer"),
}


def kind(dtype) -> str:
    """The kind of a dataframe's type, as KINDS names it."""
    for name in ("integer", "floating", "decimal", "string", "boolean", "date", "timestamp", "json"):
        if getattr(dtype, f"is_{name}")():
            return name
    return str(dtype)


def cases():
    """Every case above as its name and its expression over a table."""
    for name, build, _answer in FILTERS + ORDERED + COLUMNS + TABLES:
        yield name, build
    for name, value, _answer in VALUES + AS_POSTGRES + WINDOWS:
        yield name, by_id(value)


def rows(answer: pa.Table) -> list[tuple]:
    return [tuple(row.values()) for row in answer.to_pylist()]


class Rows(unittest.TestCase):
    """What each expression answers, on a frame with a missing value in every kind of column."""

    def test_a_filter_keeps_the_rows_stated(self):
        table = trades()
        for name, build, ids in FILTERS:
            with self.subTest(name):
                self.assertEqual(sorted(build(table).execute(params=PARAMETERS).column("id").to_pylist()), ids)

    def test_an_order_and_a_limit_answer_the_rows_stated_in_order(self):
        table = trades()
        for name, build, ids in ORDERED:
            with self.subTest(name):
                self.assertEqual(build(table).execute().column("id").to_pylist(), ids)

    def test_a_selection_answers_its_columns_in_the_order_asked(self):
        table = trades()
        for name, build, names in COLUMNS:
            with self.subTest(name):
                answer = build(table).execute()
                self.assertEqual(answer.column_names, names)
                # each column's values, the frame's own
                self.assertEqual(
                    sorted(answer.to_pylist(), key=repr), sorted(frame().select(names).to_pylist(), key=repr)
                )

    def test_a_computed_value_is_the_one_stated_for_each_row(self):
        table = trades()
        for name, value, values in VALUES + AS_POSTGRES + WINDOWS:
            with self.subTest(name):
                answer = by_id(value)(table).execute()
                self.assertEqual(answer.column("id").to_pylist(), [1, 2, 3, 4, 5])
                self.assertEqual(answer.column("v").to_pylist(), values)

    def test_a_table_made_of_the_table_answers_the_rows_stated(self):
        table = trades()
        for name, build, stated in TABLES:
            with self.subTest(name):
                self.assertEqual(rows(build(table).execute()), stated)

    def test_a_json_column_is_answered_as_its_text_and_read_by_its_keys(self):
        nested = pa.table(
            {"id": [1, 2], "s": pa.array([{"a": 1}, {"a": 2}], pa.struct([("a", pa.int64())])), "l": [[1, 2], [3]]}
        )
        table = ll.Frames().register("nested", nested)
        self.assertEqual(
            rows(table.order_by("id").select("s", "l").execute()), [('{"a":1}', "[1,2]"), ('{"a":2}', "[3]")]
        )
        self.assertEqual(rows(table.to_pyarrow()), rows(table.execute("->sort(~id->ascending())")))
        self.assertEqual(rows(table.filter(table.s.isnull()).execute()), [])


class TheQuery(unittest.TestCase):
    """An expression is the compiler's SQL island, and its answer ``Table.execute``'s own."""

    def test_an_expression_is_the_island_of_the_sql_it_is_written_as(self):
        table = trades()
        asked = table.filter(table.qty > 8).select("id")
        tree = asked.compile()
        sql = tree["body"][0]["value"]["sql"]
        # the frame's table by the island's source function, and nothing of the query outside the island
        self.assertEqual(
            " ".join(sql.split()), 'SELECT "t0"."id" FROM TB(\'trades::DB.trades\') AS "t0" WHERE "t0"."qty" > 8'
        )
        # the tree the compiler's own parser makes of that island, which Table.execute takes as it takes any query
        self.assertEqual(tree, compiler.parse("|#SQL{" + sql + "}#"))
        self.assertTrue(table.execute(tree).equals(asked.execute()))
        self.assertEqual(compiler.print_tree(tree), "|#SQL{" + sql + "}#")

    def test_the_answer_is_table_executes_own(self):
        """An Arrow table typed by its plan, as ``Table.execute`` answers the same query: its rows, its Arrow types and
        each column's ``legend.type`` -- an int32 column an Integer and an int64, whatever the dataframe called it."""
        table = trades()
        asked = table.filter(table.qty > 8).order_by("id")
        answer = asked.execute()
        self.assertIsInstance(answer, pa.Table)
        same = table.execute(asked.compile())
        self.assertTrue(answer.equals(same))
        self.assertTrue(answer.schema.equals(same.schema, check_metadata=True))
        self.assertEqual(answer.schema.field("n").type, pa.int64())
        self.assertEqual(answer.schema.field("n").metadata, {b"legend.type": b"Integer"})
        self.assertEqual(
            answer.to_pylist()[0],
            {
                "id": 1,
                "desk": "FX",
                "qty": 10.5,
                "n": 1,
                "px": Decimal("1.50"),
                "day": day(1),
                "at": moment(1),
                "ok": True,
            },
        )

    def test_the_other_ways_an_expression_answers(self):
        table = trades()
        asked = table.filter(table.qty > 8).order_by("id")
        # the rows as Arrow, a column's as its Arrow array, a single value as its Arrow scalar
        self.assertTrue(asked.to_pyarrow().equals(asked.execute()))
        self.assertEqual(asked.qty.to_pyarrow().to_pylist(), [10.5, 20.0, 30.25])
        self.assertEqual(asked.qty.sum().to_pyarrow(), pa.scalar(60.75))
        # ... and by execute() a single value is a table too, of the one column and row
        self.assertEqual(asked.qty.sum().execute().to_pylist(), [{"Sum(qty)": 60.75}])
        # the whole table (``table.execute`` is the Table's own, of a query)
        self.assertEqual(table.to_pyarrow().num_rows, 5)
        # a row limit asked at the run
        self.assertEqual(asked.execute(limit=2).column("id").to_pylist(), [1, 2])
        # to_pandas, which the dataframe's own library writes as execute(): Arrow too, never a second kind of answer
        self.assertTrue(asked.to_pandas().equals(asked.execute()))


class Types(unittest.TestCase):
    """Two judges of an expression's columns -- the dataframe's own schema, and the compiler's typing of the query it
    was written as (``Table.relation_type``, which runs nothing) -- agree on each name and, by KINDS, on each type."""

    def test_the_dataframes_schema_is_the_compilers(self):
        table = trades()
        otherwise = {}
        for name, build in cases():
            with self.subTest(name):
                asked = build(table)
                schema = asked.as_table().schema()
                typed = table.relation_type(asked.compile(params=PARAMETERS))
                self.assertEqual([column.name for column in typed], list(schema.names))
                for column in typed:
                    if kind(schema[column.name]) not in KINDS[column.type]:
                        otherwise[name] = (str(schema[column.name]), column.type)
        self.assertEqual(otherwise, TYPED_OTHERWISE)

    def test_a_nested_column_is_json(self):
        nested = pa.table({"id": [1], "s": pa.array([{"a": 1}], pa.struct([("a", pa.int64())])), "l": [[1, 2]]})
        table = ll.Frames().register("nested", nested)
        self.assertEqual([str(dtype) for dtype in table.schema().types], ["int64", "json", "json"])
        typed = [(c.name, c.type) for c in table.relation_type(table.select("s").compile())]
        self.assertEqual(typed, [("s", "meta::pure::metamodel::variant::Variant")])

    def test_a_decimal_column_has_its_frames_precision_and_scale(self):
        self.assertEqual(str(trades().schema()["px"]), "decimal(10, 2)")

    def test_a_column_of_a_type_with_no_dataframe_type_is_refused_by_name(self):
        from legend_lite import _dataframe

        table = trades()
        with self.assertRaises(ll.LegendError) as refused:
            _dataframe._ibis_type(table, compiler.Column("raw", "Byte", {}))
        self.assertEqual(refused.exception.kind, compiler.error_kind("UNSUPPORTED"))
        self.assertIn("the column 'raw' of the frame 'trades', whose type is Byte", refused.exception.message)


# what a constant condition's refusal says: it is most often the Table's own name read where a column was meant
CONSTANT = "a condition that is the constant {} (a column named as one of the Table's own names, such as 'name', is read table['name'])"

# what the refusal of a list of numbers of more than one kind says
MIXED = "isin over numbers of more than one kind ({}) yet: one kind"
# ... and of the rows two tables share where a column is computed
COMPUTED = "{} over a computed column ('{}') yet: over columns as the table holds them"
# ... and of a zero written with a minus
MINUS_ZERO = "a zero written with a minus ({}) yet: the compiler's SQL answers it without one"


def joined_on_a_constant(t):
    other = t.view()
    return t.join(other, [t.id == other.id, t.live])


# WHAT THIS API REFUSES ITSELF, before any SQL is written: an expression, and what its refusal says is not supported
REFUSED = [
    # a constant condition, alone or as a side of an `&` or a `|`
    (lambda t: t.filter(t.name == "trades"), CONSTANT.format(True)),
    (lambda t: t.filter(False), CONSTANT.format(False)),
    (lambda t: t.filter((t.id > 1) & t.live), CONSTANT.format(True)),
    (lambda t: t.filter((t.name != "x") | (t.id > 5)), CONSTANT.format(True)),
    (lambda t: t.filter(~((t.name != "x") | (t.id > 5))), CONSTANT.format(True)),
    # THE COMPILER'S FAULTS: "the same, or both missing" of a computed value or a Boolean is answered as `=`, and a
    # list of numbers of two kinds finds only those of the value's own kind
    (lambda t: t.filter(t.n.identical_to(t.n + 0)), "identical_to yet"),
    (lambda t: t.select(v=t.ok.identical_to(t.ok)), "identical_to yet"),
    (lambda t: t.filter(t.id.isin([1, 2.0, 5])), MIXED.format("a float and an integer")),
    (lambda t: t.filter(t.px.notin([Decimal("1.5"), 4])), MIXED.format("a decimal and an integer")),
    # ... and the same equality where it finds the rows two tables share: over a computed column the row of a missing
    # value was lost from an intersection, and kept by a difference
    (lambda t: t.select(v=t.n + 0).intersect(t.select(v=t.n + 0)), COMPUTED.format("Intersection", "v")),
    (lambda t: t.select(v=t.n).difference(t.select(v=t.n + 0)), COMPUTED.format("Difference", "v")),
    (lambda t: t.select(v=t.desk.upper()).intersect(t.select(v=t.desk)), COMPUTED.format("Intersection", "v")),
    (lambda t: t.select(m=t.ok).intersect(flagged(t)), COMPUTED.format("Intersection", "m")),
    (lambda t: t.select(m=t.ok).difference(flagged(t)), COMPUTED.format("Difference", "m")),
    # ITS THIRD: a zero written with a minus is answered without it, as a value or where an operation holds it
    (lambda t: t.select(v=t.qty + (-0.0)), MINUS_ZERO.format("-0.0")),
    (lambda t: t.fill_null({"qty": -0.0}), MINUS_ZERO.format("-0.0 in FillNull")),
    # a constant where a condition chooses rows, in a join's and an aggregate's too
    (lambda t: t.aggregate(c=t.count(where=t.name == "b")), CONSTANT.format(False)),
    (lambda t: t.aggregate(c=t.id.sum(where=t.live)), CONSTANT.format(True)),
    (lambda t: joined_on_a_constant(t), CONSTANT.format(True)),
    (lambda t: t.join(t.view(), t.name == "b"), CONSTANT.format(False)),
    # a filter on a window's value: the SQL the dataframe's library and its SQL writer make of it reads no table
    (
        lambda t: t.filter(t.qty > t.qty.mean().over(group_by=t.desk)),
        "a filter on a window function yet: name it as a column first (mutate), then filter on that column",
    ),
    # a table that is no frame's
    (lambda t: t.join(ibis.table({"id": "int64"}, name="other"), "id"), "the table 'other', which is no frame's"),
]


class Refusals(unittest.TestCase):
    """No fallbacks: what is not done is refused by name, as the product's ``unsupported``, and nothing is run."""

    def refused(self, run, kind: str = "UNSUPPORTED") -> ll.LegendError:
        with self.assertRaises(ll.LegendError) as refused:
            run()
        self.assertEqual(refused.exception.kind, compiler.error_kind(kind))
        return refused.exception

    def test_what_this_api_refuses_is_refused_by_name_before_anything_is_planned(self):
        table = trades()
        planned = []
        plan = table.plan
        table.plan = lambda query: planned.append(query) or plan(query)
        for build, what in REFUSED:
            with self.subTest(what=what):
                asked = build(table)
                for run in (asked.compile, asked.execute, asked.to_pyarrow):
                    self.assertEqual(self.refused(run).message, f"the dataframe API does not support {what}")
        self.assertEqual(planned, [], "a refusal comes before any plan")
        # and the plan is asked for by what is not refused: the count above is no accident of the test
        table.filter(table.qty > 8).execute()
        self.assertEqual(len(planned), 1)

    def test_what_the_island_does_not_read_is_the_compilers_refusal_with_the_sql_it_read(self):
        frames = ll.Frames()
        table = frames.register("trades", frame())
        ran = []
        run = frames.run
        frames.run = lambda plan, params=None: ran.append(plan) or run(plan, params)
        for name, build, word in UNREAD:
            with self.subTest(name):
                refused = self.refused(build(table).execute)
                # the compiler's own words, with a position in the SQL, and that SQL
                self.assertIn("#SQL{...}# at line ", refused.message)
                self.assertIn(word, refused.message)
                self.assertIn("\nThe dataframe expression, as the SQL the compiler read:\nSELECT\n", refused.message)
                self.assertIn("TB('trades::DB.trades')", refused.message)
        self.assertEqual(ran, [], "nothing is run of a query the compiler refused")
        table.filter(table.qty > 8).execute()
        self.assertEqual(len(ran), 1)

    def test_a_json_column_is_not_compared(self):
        """Postgres compares a jsonb value by rules of its own, which the island does not read yet."""
        nested = pa.table({"id": [1, 2], "s": pa.array([{"a": 1}, {"a": 2}], pa.struct([("a", pa.int64())]))})
        table = ll.Frames().register("nested", nested)
        for build in (lambda t: t.filter(t.s == '{"a":1}'), lambda t: t.filter(t.s == t.s)):
            self.assertIn("a comparison of a jsonb value", self.refused(build(table).execute).message)

    def test_what_the_library_asks_of_a_backend_and_this_is_not_is_refused_by_name(self):
        table = trades()
        asked = table.filter(table.qty > 8)
        # a query as SQL text, and a table kept in the database
        self.assertIn(
            "does not support sql: a query written as SQL is the compiler's own to read",
            self.refused(lambda: asked.sql("SELECT 1")).message,
        )
        self.assertIn("does not support cache: a frame is registered", self.refused(asked.cache).message)
        # and where the library names the place an expression runs, in its own words, it names this
        self.assertEqual(repr(asked.get_backend()), "legend-lite's dataframe API")
        for name, arguments in (
            ("to_csv", ("rows.csv",)),
            ("to_delta", ("rows",)),
            ("to_json", ("rows.json",)),
            ("to_pandas_batches", ()),
            ("to_parquet", ("rows.parquet",)),
            ("to_parquet_dir", ("rows",)),
            ("to_polars", ()),
            ("to_pyarrow_batches", ()),
            ("to_torch", ()),
            ("to_xlsx", ("rows.xlsx",)),
        ):
            with self.subTest(name=name):
                refused = self.refused(lambda name=name, arguments=arguments: getattr(asked, name)(*arguments))
                self.assertIn(
                    f"does not support {name}: execute() and to_pyarrow() answer an Arrow table", refused.message
                )

    def test_a_run_option_is_refused_by_name_and_a_parameter_needs_its_value(self):
        table = trades()
        asked = table.filter(table.qty > 8)
        self.assertIn("the option chunk_size", self.refused(lambda: asked.execute(chunk_size=10)).message)
        unvalued = self.refused(table.filter(table.qty > PARAMETER).execute, "PARAMETERS")
        self.assertIn("(float64) has no value: execute(params={parameter: value})", unvalued.message)
        # ... given to the parameter itself, never to a name
        named = self.refused(lambda: table.filter(table.qty > PARAMETER).execute(params={"p": 15.0}), "PARAMETERS")
        self.assertIn("'p' is no parameter: a value is given to the parameter itself", named.message)
        # ... and a float given is a float written: the float answered, or, a zero with a minus, refused as that is
        asked = table.limit(1).select(v=PARAMETER)
        for given in (0.1 + 0.2, Decimal("0.11954477216099191"), 6.62607015e-34):
            with self.subTest(given=given):
                (answered,) = asked.execute(params={PARAMETER: given}).column("v").to_pylist()
                self.assertEqual(answered.hex(), float(given).hex())
        refused = self.refused(lambda: asked.execute(params={PARAMETER: -0.0}))
        self.assertEqual(refused.message, "the dataframe API does not support " + MINUS_ZERO.format("-0.0"))
        # ... in a list given too
        several: Any = ibis.param(dt.dtype("array<float64>"))  # typed a scalar by the library, and a list
        listed = table.limit(1).select(v=several.unnest())
        self.assertEqual(listed.execute(params={several: [1.5, 2.5]}).column("v").to_pylist(), [1.5, 2.5])
        refused = self.refused(lambda: listed.execute(params={several: [1.5, -0.0]}))
        self.assertEqual(refused.message, "the dataframe API does not support " + MINUS_ZERO.format("-0.0"))

    def test_a_float_written_is_the_float_answered(self):
        """No float arrives as its neighbour. Each one written comes back the float it was, bit for bit, whatever its
        digits, its decimal places or its size -- the smallest and the largest a float holds among them -- held here
        over floats of every size, the same ones at each run. (A zero with a minus is refused: ``REFUSED``.)"""
        table = trades()
        seeded = random.Random(20261124)
        floats = [0.1, -2.5, 123456789.012345, 999999999999999.0, 1e-22, 1.23456789012345e-8, 7e14, 0.0]
        floats += [1e15, 1e20, 1e22, -5e20, 1.5e18, 4503599627370496.0, math.pi, 1 / 3, 1234567890.123457]
        floats += [0.1 + 0.2, 0.9927456070959739, 6.62607015e-34, 1e23, 5e35, 7e280, 1e-40, 123456789012345678.0]
        floats += [5e-324, 2.2250738585072014e-308, 1.7976931348623157e308, -1.7976931348623157e308]
        floats += [seeded.uniform(-1e6, 1e6) for _ in range(120)] + [seeded.random() for _ in range(120)]
        floats += [round(seeded.uniform(-1e9, 1e9), seeded.randint(0, 6)) for _ in range(120)]
        floats += [float(f"{seeded.randint(1, 10**17)}e{seeded.randint(-330, 290)}") for _ in range(240)]
        # ... and of every pattern of bits a float can be, the finite ones
        patterns = (struct.unpack("<d", seeded.randbytes(8))[0] for _ in range(240))
        floats += [value for value in patterns if math.isfinite(value)]
        self.assertGreater(len(floats), 800)
        for start in range(0, len(floats), 200):
            written = floats[start : start + 200]
            one = table.limit(1).select(**{f"v{at}": ibis.literal(value) for at, value in enumerate(written)})
            (answered,) = one.execute().to_pylist()
            self.assertEqual(
                [answered[f"v{at}"].hex() for at in range(len(written))], [float(value).hex() for value in written]
            )


class TheDoor(unittest.TestCase):
    """A Table is a dataframe by the names it does not define; its own answer as they did."""

    def test_the_tables_own_names_answer_as_they_did(self):
        table = trades()
        self.assertEqual((table.name, table.live, table.accessor), ("trades", True, "#>{trades::DB.trades}#"))
        self.assertIsInstance(table.columns[0], compiler.Column)
        self.assertEqual([c.name for c in table.columns], frame().column_names)
        self.assertEqual(sorted(table.execute("->filter(x|$x.qty > 8)")["id"].to_pylist()), [1, 2, 3])
        self.assertIsInstance(table.plan("->limit(1)"), compiler.Plan)
        with self.assertRaises(TypeError):
            table.execute()  # the Table's own, of a query: the whole table as a dataframe is table.to_pyarrow()

    def test_a_private_name_is_never_handed_on(self):
        table = trades()
        for name in ("_repr_html_", "_ipython_display_", "__deepcopy__", "__arrow_c_stream__", "_nope"):
            with self.subTest(name=name):
                self.assertFalse(hasattr(table, name))

    def test_a_name_that_is_nothing_is_an_attribute_error(self):
        table = trades()
        self.assertFalse(hasattr(table, "nope"))
        self.assertIsNone(getattr(table, "nope", None))

    def test_a_table_not_yet_made_hands_no_name_on(self):
        """What copies an object asks one for names before its attributes are set."""
        blank = object.__new__(type(trades()))
        for name in ("filter", "name", "columns"):
            with self.subTest(name=name):
                self.assertFalse(hasattr(blank, name))

    def test_a_table_is_no_container_as_a_dataframe_is_none(self):
        table = trades()
        self.assertIn("qty", table)
        self.assertNotIn("nope", table)
        for run in (lambda: iter(table), lambda: list(table), lambda: len(table)):
            with self.assertRaises(TypeError):
                run()

    def test_the_names_a_table_lists_are_its_own_the_operations_and_its_columns(self):
        listed = dir(trades())
        for name in ("execute", "columns", "plan", "filter", "order_by", "select", "qty", "desk"):
            with self.subTest(name=name):
                self.assertIn(name, listed)

    def test_a_column_named_as_one_of_the_tables_own_names_is_read_in_brackets(self):
        table = ll.Frames().register("books", pa.table({"name": ["a", "b"], "model": [1, 2]}))
        self.assertEqual(table.name, "books")
        self.assertEqual(table.filter(table["name"] == "b").execute().to_pylist(), [{"name": "b", "model": 2}])
        self.assertEqual(table.filter(table["model"] > 1).select("name").execute().to_pylist(), [{"name": "b"}])

    def test_ibis_is_imported_at_the_first_dataframe_operation_never_with_the_frames(self):
        """In a process of its own, where nothing has imported it yet."""
        body = """
            import sys
            import pyarrow as pa
            import legend_lite as ll
            table = ll.Frames().register("t", pa.table({"a": [1, 2, 3]}))
            before = "ibis" in sys.modules, table.execute("->filter(x|$x.a > 1)").num_rows
            rows = table.filter(table.a > 1).execute().num_rows
            print(before, rows, "ibis" in sys.modules)
        """
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
        ran = subprocess.run(
            [sys.executable, "-c", textwrap.dedent(body)],
            check=False,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        self.assertEqual((ran.returncode, ran.stdout.strip()), (0, "(False, 2) 2 True"), ran.stderr)

    def test_a_frame_read_at_each_query_is_a_dataframe_of_its_columns_as_they_are_now(self):
        held = {"frame": pa.table({"a": [1, 2, 3]})}
        table = ll.Frames().register("live", lambda: held["frame"])
        asked = table.filter(table.a > 1)
        self.assertEqual(asked.execute().to_pylist(), [{"a": 2}, {"a": 3}])
        # its rows changed, and a column gained: the expression made before reads the frame as it is now, and the new
        # column is a dataframe's at once (no query between)
        held["frame"] = pa.table({"a": [5, 0], "b": ["x", "y"]})
        self.assertEqual(table.filter(table.b == "y").execute().to_pylist(), [{"a": 0, "b": "y"}])
        self.assertEqual(sorted(table["b"].execute().column("b").to_pylist()), ["x", "y"])
        # its rows changed alone: the expression made before reads the frame as it is now
        again = table.filter(table.a > 1)
        held["frame"] = pa.table({"a": [7, 1], "b": ["p", "q"]})
        self.assertEqual(again.execute().to_pylist(), [{"a": 7, "b": "p"}])

    def test_an_expression_is_refused_once_its_frames_columns_are_no_longer_the_ones_it_was_built_over(self):
        """Its meaning was fixed by them. "These columns" is written as every column where they were every column,
        a union pairs columns by their places, and numbers sorted as text are another answer: each without a word."""
        shapes = {
            "gained": ({"a": [10, 9], "b": ["x", "y"], "z": [1, 2]}, "z"),
            "lost": ({"a": [10, 9]}, "b"),
            "renamed": ({"a": [10, 9], "c": ["x", "y"]}, "b, c"),
            "of another type": ({"a": ["10", "9"], "b": ["x", "y"]}, "a"),
            "in another order": ({"b": ["x", "y"], "a": [10, 9]}, "their order"),
        }
        for how, (columns, changed) in shapes.items():
            with self.subTest(how):
                held = {"frame": pa.table({"a": [10, 9], "b": ["x", "y"]})}
                table = ll.Frames().register("live", lambda held=held: held["frame"])
                asked = table.select("a", "b").order_by(table.a.desc())
                self.assertEqual(asked.execute().to_pylist(), [{"a": 10, "b": "x"}, {"a": 9, "b": "y"}])
                held["frame"] = pa.table(columns)
                with self.assertRaises(ll.LegendError) as refused:
                    asked.execute()
                self.assertEqual(
                    refused.exception.message,
                    f"the dataframe API does not support an expression built before the frame 'live' changed its "
                    f"columns ({changed}): build it again",
                )
                # built again, it is the frame's as it is
                self.assertEqual(table.limit(5).execute().column_names, list(columns))

    def test_a_column_a_frame_has_gained_is_found_however_it_is_first_asked_for(self):
        """With no query between: by its name, in brackets, and named to an operation -- as text, as the library's
        deferred column, or in a function of the table."""
        for ask, names in (
            (lambda t: t.b, ["b"]),
            (lambda t: t["b"], ["b"]),
            (lambda t: t[["a", "b"]], ["a", "b"]),
            (lambda t: t.select("b"), ["b"]),
            (lambda t: t.order_by("b"), ["a", "b"]),
            (lambda t: t.drop("b"), ["a"]),
            (lambda t: t.filter(ibis._.b == "y"), ["a", "b"]),
            (lambda t: t.filter(lambda row: row.b == "y"), ["a", "b"]),
        ):
            held = {"frame": pa.table({"a": [1, 2]})}
            table = ll.Frames().register("live", lambda held=held: held["frame"])
            self.assertNotIn("b", table)
            held["frame"] = pa.table({"a": [5, 0], "b": ["x", "y"]})
            self.assertEqual(ask(table).execute().column_names, names)
            # and its columns are, from then, the frame's as it was read
            self.assertIn("b", table)
            self.assertEqual(table.schema().names, ("a", "b"))

    def test_a_name_that_is_nothing_reads_a_frame_once_and_is_an_attribute_error_whatever_the_read_does(self):
        held = {"frame": pa.table({"a": [1, 2]}), "reads": 0, "gone": False}

        def read():
            held["reads"] += 1
            if held["gone"]:
                raise RuntimeError("source gone")
            return held["frame"]

        table = ll.Frames().register("live", read)
        before = held["reads"]
        self.assertFalse(hasattr(table, "nope"))
        self.assertEqual(held["reads"], before + 1)
        # a name that is the table's or a column's reads nothing
        self.assertEqual((table.name, table.a.get_name()), ("live", "a"))
        self.assertEqual(held["reads"], before + 1)
        # the frame's own function failing: still no such name, never the function's error
        held["gone"] = True
        self.assertFalse(hasattr(table, "nope"))
        self.assertIsNone(getattr(table, "nope", None))
        with self.assertRaises(ibis_exceptions.IbisTypeError):
            _ = table["nope"]
        # a frame read once is never read again for a name
        static = trades()
        self.assertFalse(hasattr(static, "nope"))

    def test_an_expression_of_a_table_registered_again_is_refused_as_the_table_is(self):
        frames = ll.Frames()
        old = frames.register("trades", frame())
        asked = old.filter(old.qty > 8)
        new = frames.register("trades", frame())
        # ... and so is one that names the old table anywhere: its column in the new table's filter, a join with it
        mixed = (new.filter(old.qty > 8).execute, new.join(old.view(), "id").execute)
        for run in (asked.execute, lambda: old.execute("->limit(1)"), *mixed):
            with self.assertRaises(ValueError) as refused:
                run()
            self.assertIn("registered again or unregistered: use the new table", str(refused.exception))
        self.assertEqual(new.filter(new.qty > 8).execute().num_rows, 3)
        # a copy of a Table is the Table: one registration, by either
        self.assertEqual(new.filter(copy.copy(new).qty > 8).execute().num_rows, 3)
        # and an expression that reads no frame's table is refused by name
        with self.assertRaises(ll.LegendError) as unread:
            new.get_backend().execute(ibis.literal(1))
        self.assertIn("an expression that reads no frame's table", unread.exception.message)
        frames.unregister("trades")
        with self.assertRaises(ValueError):
            new.filter(new.qty > 8).execute()

    def test_another_frames_table_is_taken_where_a_dataframe_is(self):
        """Handed to an operation as a dataframe is (a query over two frames is not planned yet: refused by name, and
        by this API -- an operation that did not take the Table would fail in the library first)."""
        frames = ll.Frames()
        table = frames.register("trades", frame())
        desks = frames.register("desks", pa.table({"desk": ["FX", "EQ"], "head": ["a", "b"]}))
        joined = table.join(desks, "desk")
        self.assertEqual(joined.columns, (*frame().column_names, "head"))
        with self.assertRaises(ll.LegendError) as refused:
            joined.execute()
        self.assertEqual(
            refused.exception.message,
            "the dataframe API does not support an expression over the frames desks, trades yet: one frame",
        )
        # the tables of two Frames are, to the library, of two places to run: its own refusal
        elsewhere = ll.Frames().register("desks", pa.table({"desk": ["FX"], "head": ["a"]}))
        with self.assertRaises(ibis_exceptions.IbisError):
            table.join(elsewhere, "desk").execute()
