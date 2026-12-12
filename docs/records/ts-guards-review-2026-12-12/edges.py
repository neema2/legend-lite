"""What each database answers, natively, at the edges lite guards: date arithmetic past the range, division by zero,
domains of sqrt/ln/asin, bad parses, integer overflow. Prints each expression's answer or the error's first line."""
import sys
CASES = [
    ("date + 3 months near the end of 9999", "DATE '9999-11-15' + INTERVAL 3 MONTH", "DATEADD(MONTH, 3, DATE '9999-11-15')"),
    ("date + 3 months past 9999 (year 10000)", "DATE '9999-12-31' + INTERVAL 1 DAY", "DATEADD(DAY, 1, DATE '9999-12-31')"),
    ("a date in year 10000 written", "DATE '10000-01-01'", "TO_DATE('10000-01-01')"),
    ("date far past (year 300000)", "DATE '9999-01-01' + INTERVAL 300000 YEAR", "DATEADD(YEAR, 300000, DATE '9999-01-01')"),
    ("integer / 0", "CAST(1 AS BIGINT) / CAST(0 AS BIGINT)", "1 / 0"),
    ("integer // 0 (integer division)", "CAST(1 AS BIGINT) // CAST(0 AS BIGINT)", "DIV0(1, 0)"),
    ("double / 0.0", "CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)", "CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)"),
    ("decimal / 0", "CAST(1 AS DECIMAL(10,2)) / CAST(0 AS DECIMAL(10,2))", "CAST(1 AS DECIMAL(10,2)) / CAST(0 AS DECIMAL(10,2))"),
    ("integer % 0", "CAST(5 AS BIGINT) % CAST(0 AS BIGINT)", "MOD(5, 0)"),
    ("sqrt(-1)", "SQRT(CAST(-1 AS DOUBLE))", "SQRT(-1)"),
    ("ln(0)", "LN(CAST(0 AS DOUBLE))", "LN(0)"),
    ("ln(-1)", "LN(CAST(-1 AS DOUBLE))", "LN(-1)"),
    ("asin(2)", "ASIN(CAST(2 AS DOUBLE))", "ASIN(2)"),
    ("power(0, -1)", "POWER(CAST(0 AS DOUBLE), -1)", "POWER(0, -1)"),
    ("bigint overflow (max + 1)", "CAST(9223372036854775807 AS BIGINT) + CAST(1 AS BIGINT)", "9223372036854775807 + 1"),
    ("parse int of 'x'", "CAST('x' AS BIGINT)", "CAST('x' AS BIGINT)"),
    ("parse date of '2020-02-30'", "CAST('2020-02-30' AS DATE)", "TO_DATE('2020-02-30')"),
    ("1e308 * 10 (float overflow)", "CAST(1e308 AS DOUBLE) * 10", "CAST(1e308 AS DOUBLE) * 10"),
]
def run(name, execute):
    for label, duck, snow in CASES:
        sql = duck if name != 'snowflake' else snow
        try:
            v = execute(sql)
            print(f"{name:9s} | {label:40s} | {v!r}")
        except Exception as e:
            print(f"{name:9s} | {label:40s} | ERROR {str(e).splitlines()[0][:110]}")
which = sys.argv[1]
if which == 'duckdb':
    import duckdb; con = duckdb.connect()
    run('duckdb', lambda s: con.execute('SELECT ' + s).fetchone()[0])
elif which == 'sqlite':
    import sqlite3; con = sqlite3.connect(':memory:')
    m = {"DATE '9999-11-15' + INTERVAL 3 MONTH": "date('9999-11-15', '+3 months')", "DATE '9999-12-31' + INTERVAL 1 DAY": "date('9999-12-31', '+1 day')",
         "DATE '10000-01-01'": "date('10000-01-01')", "DATE '9999-01-01' + INTERVAL 300000 YEAR": "date('9999-01-01', '+300000 years')",
         "CAST(1 AS BIGINT) // CAST(0 AS BIGINT)": "CAST(1 AS INTEGER) / CAST(0 AS INTEGER)", "CAST('2020-02-30' AS DATE)": "date('2020-02-30')"}
    run('sqlite', lambda s: con.execute('SELECT ' + m.get(s, s).replace('DOUBLE', 'REAL').replace('BIGINT', 'INTEGER')).fetchone()[0])
if which == 'snowflake':
    import os, re, snowflake.connector
    props = {}
    for line in open(os.path.expanduser('~/.legendlite/cloud-pct.properties')):
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1); props[k.strip()] = v.strip().replace('\\:', ':').replace('\\=', '=')
    host = re.match(r'jdbc:snowflake://([^/?]+)', props['snowflake.url']).group(1)
    role = re.search(r'role=([^&]+)', props['snowflake.url']).group(1)
    con = snowflake.connector.connect(host=host, account=host.split('.snowflakecomputing.com')[0], role=role,
        user=props['snowflake.property.user'], private_key_file=props['snowflake.property.private_key_file'],
        private_key_file_pwd=props.get('snowflake.property.private_key_file_pwd'),
        warehouse=props['snowflake.warehouse'], database=props['snowflake.database'])
    cur = con.cursor()
    run('snowflake', lambda s: (cur.execute('SELECT ' + s), cur.fetchone()[0])[1])
    con.close()
