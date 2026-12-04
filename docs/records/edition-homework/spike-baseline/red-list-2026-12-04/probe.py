# TEMPORARY: print each refused body's sentence in LeanSqlCorpusTest; applied in the build tree only, reverted after
F='spec/src/test/java/com/legend/rcorpus/LeanSqlCorpusTest.java'
s=open(F).read()
old="""                if (!com.legend.leansql.LeanSqlBaseline.isRefusal(e)) {
                    throw e;
                }"""
assert s.count(old)==1
s=s.replace(old, old+"""
                System.out.println("[leanrefused]\\t" + t.fqn() + "\\t" + e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).split("\\n")[0]);""")
open(F,'w').write(s); print("applied")
