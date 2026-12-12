"""Run lite's DuckDB SQL and a lean SQL over the replay samples; compare answers row for row."""
import sys, json, io, csv, duckdb
samples = json.load(open(sys.argv[1]))
con = duckdb.connect()
types = {'symbol':'VARCHAR','asset_class':'VARCHAR','date':'DATE','tenor':'VARCHAR','series':'VARCHAR','currency':'VARCHAR','volume':'BIGINT'}
for page in ('gallery', 'markets'):
    for name, text in samples.items():
        rows = list(csv.reader(io.StringIO(text)))
        cols = rows[0]
        con.execute(f"CREATE TABLE {page}_{name} (" + ", ".join(f'"{c}" {types.get(c, "DOUBLE")}' for c in cols) + ")")
        con.executemany(f"INSERT INTO {page}_{name} VALUES (" + ",".join("?" * len(cols)) + ")",
                        [[None if v == '' else v for v in r] for r in rows[1:] if r])
lite = con.execute(open(sys.argv[2]).read()).fetchall()
lean = con.execute(open(sys.argv[3]).read()).fetchall()
lite = sorted(lite, key=lambda r: r[0]); lean = sorted(lean, key=lambda r: r[0])
print("rows", len(lite), len(lean))
worst = 0.0
scale = max(abs(r[1]) for r in lite if r[1] is not None)
for a, b in zip(lite, lean):
    assert a[0] == b[0], (a, b)
    if a[1] is None or b[1] is None:
        assert a[1] is None and b[1] is None, (a, b); continue
    worst = max(worst, abs(a[1] - b[1]) / scale)
print("largest difference over the series' scale:", worst)
