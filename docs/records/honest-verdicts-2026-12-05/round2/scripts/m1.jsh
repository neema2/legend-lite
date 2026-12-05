import com.legend.executionplan.ExecutionPlan;
import com.legend.result.CellText;
var c = new ExecutionPlan.Column("number", "String", new ExecutionPlan.Multiplicity(1, 1), null, null, null, null);
System.out.println("CSV/text cell (CellText.pure):  " + CellText.pure(Long.valueOf(11), c));
System.out.println("JSON cell (CellText.pureJson): " + com.legend.json.Json.toCompact(CellText.pureJson(Long.valueOf(11), c)));
System.out.println("JSON of the String '11':       " + com.legend.json.Json.toCompact(CellText.pureJson("11", c)));
/exit
