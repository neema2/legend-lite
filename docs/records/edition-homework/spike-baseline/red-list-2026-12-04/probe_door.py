# TEMPORARY: the measure admits as the corpus door does (SqlTextAtTheDoor.marked over UpstreamPrints.marked), plus the refusal print
F='spec/src/test/java/com/legend/rcorpus/LeanSqlCorpusTest.java'
s=open(F).read()
old="TestPlan plan = com.legend.testdoor.TestExecution.planBody(com.legend.compat.UpstreamPrints.marked("
assert s.count(old)==1
s=s.replace(old,"TestPlan plan = com.legend.testdoor.TestExecution.planBody(com.legend.compat.SqlTextAtTheDoor.marked(com.legend.compat.UpstreamPrints.marked(")
old2="Compiler.queryResolved(corpus.context(), resolved))),"
assert s.count(old2)==1
s=s.replace(old2,"Compiler.queryResolved(corpus.context(), resolved)))),")
open(F,'w').write(s); print("door applied")
