# TEMPORARY: print the measured statements of the objectReferenceIn family
F='spec/src/test/java/com/legend/rcorpus/LeanSqlCorpusTest.java'
s=open(F).read()
old="                steps(plan.steps(), productSql, productNodes);"
assert s.count(old)==1
s=s.replace(old, old+"""
                if (family.endsWith("objectReferenceIn")) { for (String q : productSql) { System.out.println("[leanstmt]\\t" + t.fqn() + "\\t" + q.length() + "\\t" + q.replace("\\n", "\\\\n")); } }""")
open(F,'w').write(s); print("stmts applied")
