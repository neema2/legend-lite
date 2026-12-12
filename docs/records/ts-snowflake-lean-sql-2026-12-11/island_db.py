import math, duckdb, datetime
def prices(n, f): return [round(f(i) * 100) / 100.0 for i in range(n)]
AAA = prices(12, lambda i: 100 * (1 + 0.03 * math.sin(i / 2.0) + 0.004 * i))
BBB = prices(12, lambda i: 50 * (1 + 0.02 * math.cos(i / 1.7) + 0.002 * i))
FIRST = datetime.date(2024, 1, 20)
def con():
    c = duckdb.connect()
    for t in ('prices', 'section'):
        c.execute(f"CREATE TABLE {t} (symbol VARCHAR, day DATE, close DOUBLE)")
    c.execute("CREATE TABLE instruments (ticker VARCHAR, sector VARCHAR)")
    rows = [(s, FIRST + datetime.timedelta(days=i), v) for s, vs in (('AAA', AAA), ('BBB', BBB)) for i, v in enumerate(vs)]
    c.executemany("INSERT INTO prices VALUES (?, ?, ?)", rows)
    return c
def rows_for_snowflake():
    return [(s, (FIRST + datetime.timedelta(days=i)).isoformat(), v) for s, vs in (('AAA', AAA), ('BBB', BBB)) for i, v in enumerate(vs)]
