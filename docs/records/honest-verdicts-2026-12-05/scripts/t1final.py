import collections
W='/tmp/claude-0/s/698947322181/scratchpad/work'
out=open(W+'/t1final.tsv','w'); c=collections.Counter()
msgs={l.split('\t',1)[0]:l.rstrip('\n').split('\t',1)[1] for l in open(W+'/t1movers.tsv')}
for l in open(W+'/t1classified.tsv'):
    lane,T,n,cls,why=l.rstrip('\n').split('\t')
    m=msgs[n]
    if m.startswith('accepted-divergence WITNESS MISSING'):
        cls,why='RULED','accepted roster row (duckdb-accepted-roster.txt) whose witness is the untyped spelling; same divergence, prefixed: '+why
    elif 'declared=Number' in why and 'declared=?' not in why:
        cls,why='HARNESS ARTIFACT','declared Number takes its column\'s type (equality rule, "a type only a column gives"): the column is DOUBLE/FLOAT so ours=float is right; H2 gives DECIMAL/DECFLOAT: '+why
    elif 'declared=?' in why:
        cls,why='UNSURE','object-query frame, no declared types reach the referee; ours carries an exact number where the model declares Float (e.g. simple::Trade.quantity : Float[1], tradeTable.quantity FLOAT). Settle: print the typed row cell class and declared type for one (testLessThan) via corpus_one. If ours really holds an Integer for a Float property -> PRODUCT DEFECT: '+why
    elif n.endswith(('testNestedCaseFlattensToSingleCase','testNestedIfFlattensToSingleCase','testConsistencyWithNullsInColumnToColumnComparison')):
        cls,why='SWITCH ARTIFACT','an enum/discriminator decode keyed on the spelled cell that the T1 prefix still breaks (passes at baseline; the decoded names match)'
    elif n.endswith('simpleGroupByAggFuncAsLambdaWithTake'):
        cls,why='HARNESS ARTIFACT','page membership: golden H2 SUM gives exact 345, ours declared Float'
    c[cls]+=1; out.write('\t'.join([lane,T,n,cls,why[:500]])+'\n')
print(c)
