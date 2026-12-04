import re,sys
L='/home/user/legend-lite/core/src/test/java/com/legend/leansql/LeanSqlBaseline.java'
C='/home/user/legend-lite/core/src/test/java/com/legend/leansql/CastCaseCensus.java'
s=open(L).read()
a='                        p = PlanJson.write(plan).length();\n'
assert s.count(a)==1, 'L anchor'
s=s.replace(a,a+'                        if (family.equals("let")) { System.out.println("[letstmt]\\t" + type.name() + "\\t" + expression.replace("\\n", "\\\\n").replace("\\t", " ") + "\\t" + ch + "\\t" + String.join(" ;; ", statements).replace("\\n", "\\\\n")); }\n')
r='                        refused = true;\n'
assert s.count(r)==1, 'R anchor'
s=s.replace(r,r+'                        if (expression.contains("second=1)]")) { System.out.println("[letref]\\t" + type.name() + "\\t" + e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).split("\\n")[0]); }\n')
open(L,'w').write(s)
c=open(C).read()
b='                new Counter(type.name(), out).rewriteRoot(passed);\n'
assert c.count(b)==1, 'C anchor'
c=c.replace(b,'                long ca0 = out.get(new Key(type.name(), "carrier"))[0], pr0 = out.get(new Key(type.name(), "print"))[0], cc0 = out.get(new Key(type.name(), "carrier"))[1], pc0 = out.get(new Key(type.name(), "print"))[1];\n'+b+'                System.out.println("[ccc]\\t" + type.name() + "\\t" + expression.replace("\\n", "\\\\n").replace("\\t", " ") + "\\t" + (out.get(new Key(type.name(), "carrier"))[0] - ca0) + "\\t" + (out.get(new Key(type.name(), "print"))[0] - pr0) + "\\t" + (out.get(new Key(type.name(), "carrier"))[1] - cc0) + "\\t" + (out.get(new Key(type.name(), "print"))[1] - pc0));\n')
open(C,'w').write(c)
print('applied')
