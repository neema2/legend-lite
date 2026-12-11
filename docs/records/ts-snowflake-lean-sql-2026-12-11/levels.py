"""Per SELECT level: its alias, each projected column, and the inner columns it reads (count).
Also the 'written-out' size of each column: its expression's node count with each inner column
read replaced by that column's written-out size (memoized), i.e. what full inlining produces."""
import sys, sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import build_scope, traverse_scope

sql = open(sys.argv[1]).read()
tree = sqlglot.parse_one(sql, read='snowflake')
if '--qualify' in sys.argv:
    from sqlglot.optimizer.qualify import qualify
    cols = {c: 'DOUBLE' for c in ['symbol','asset_class','date','open','high','low','close','volume']}
    tree = qualify(tree, dialect='snowflake', schema={'gallery_prices': cols, 'GALLERY_PRICES': cols}, identify=False, quote_identifiers=False)
root = build_scope(tree)
sizes = {}   # (id(select), colname) -> size
def size_of_select(scope):
    sel = scope.expression
    if not isinstance(sel, exp.Select):
        return
    out = {}
    for proj in sel.expressions:
        name = proj.alias_or_name
        total = 0
        reads = {}
        for node in proj.walk():
            if isinstance(node, exp.Column):
                src = scope.sources.get(node.table)
                key = node.name
                inner = 1
                if isinstance(src, sqlglot.optimizer.scope.Scope):
                    inner = sizes.get((id(src.expression), key), 1)
                    reads[(node.table, key)] = reads.get((node.table, key), 0) + 1
                total += inner
            else:
                total += 1
        sizes[(id(sel), name)] = total
        out[name] = (total, reads)
    return out

levels = []
for scope in traverse_scope(tree):   # inner scopes first
    r = size_of_select(scope)
    if r is not None:
        alias = None
        p = scope.expression.parent
        if isinstance(p, (exp.Subquery, exp.CTE)):
            alias = p.alias
        levels.append((alias, r))

for alias, r in levels:
    print(f"== {alias}")
    for name, (total, reads) in r.items():
        rd = ", ".join(f"{k[1]}x{v}" if v > 1 else k[1] for k, v in reads.items())
        print(f"   {name:16s} size={total:.3g}  reads: {rd}")
