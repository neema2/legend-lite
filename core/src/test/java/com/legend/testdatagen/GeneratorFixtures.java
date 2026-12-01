// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdatagen;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.testbackend.TestBackend;

import java.util.List;

/** The generated test data program's store, query, lets and typing (step 9, 2026-11-30: out of
 *  GeneratedTestDataProgramTest, which runs test bodies and moved to compatibility/test-runner; the core's
 *  GeneratorSpliceTest reads these, and so does that test). */
final class GeneratorFixtures {

    private GeneratorFixtures() {
    }

    static final String STORE = """
            ###Relational
            Database t::DB
            (
              Table PERSON (ID INTEGER PRIMARY KEY, NAME VARCHAR(40), MANAGERID INTEGER)
              Table BICYCLE (ID INTEGER PRIMARY KEY, PERSONID INTEGER)
              Table FLAG (ID INTEGER PRIMARY KEY, ACTIVE BIT)
              Table pet (id INTEGER PRIMARY KEY, name VARCHAR(20))
              Join Person_Bicycle(PERSON.ID = BICYCLE.PERSONID)
            )
            ###Pure
            import meta::relational::metamodel::*;
            Class t::Person { name: String[0..1]; bicycles: t::Bicycle[*]; }
            Class t::Bicycle { id: Integer[1]; }
            Class t::Flag { id: Integer[1]; active: Boolean[0..1]; }
            Class t::Pet { name: String[0..1]; }
            // a user function that reads the database, and one that reaches nothing
            function t::names():String[*] { t::Person.all().name }
            function t::two():Integer[1] { 1 + 1 }
            function meta::relational::testDataGeneration::getTable(database: Database[1], schema: String[1],
                table: String[1]):meta::relational::metamodel::relation::Table[1]
            {
               $database->meta::relational::metamodel::schema($schema)->toOne()
                   ->meta::relational::metamodel::table($table)->toOne()
            }
            // upstream's own test helpers (core_relational/relational/testDataGeneration/tests/testDataGeneration.pure),
            // the extensions argument dropped (lite's platform has no relationalExtensions program)
            function t::assertTestData(s1 : String[1], s2 : String[1], db: Database[1]):Boolean[1]
            {
               let setUpSQLs1 = meta::alloy::service::execution::setUpDataSQLs($s1, $db);
               let setUpSQLs2 = meta::alloy::service::execution::setUpDataSQLs($s2, $db);
               assertSameElements($setUpSQLs1, $setUpSQLs2);
            }
            function t::loadAndTestExecution(query: FunctionDefinition<Any>[1], parametersValues:Any[*],
                mapping: meta::pure::mapping::Mapping[1], runtime: meta::core::runtime::Runtime[1], data:String[1],
                db: Database[1]):Boolean[1]
            {
               let testConnection = $runtime.connectionStores.connection->toOne()
                   ->cast(@meta::external::store::relational::runtime::TestDatabaseConnection);
               let setUpSQLs = meta::alloy::service::execution::setUpDataSQLs($data, $db);
               $setUpSQLs->map(sql | meta::relational::metamodel::execute::executeInDb($sql, $testConnection));
               let plan = meta::pure::executionPlan::executionPlan($query, $mapping, $runtime, []);
               let result = $plan->meta::pure::executionPlan::execute($parametersValues, []);
               $result.values->isNotEmpty() && (!$result.values->at(0)->instanceOf(meta::pure::tds::TabularDataSet)
                   || $result.values->at(0)->cast(@meta::pure::tds::TabularDataSet).rows->isNotEmpty());
            }
            ###Mapping
            Mapping t::M
            (
              t::Person: Relational { ~mainTable [t::DB]PERSON name: [t::DB]PERSON.NAME,
                bicycles: [t::DB]@Person_Bicycle }
              t::Bicycle: Relational { ~mainTable [t::DB]BICYCLE id: [t::DB]BICYCLE.ID }
              t::Flag: Relational { ~mainTable [t::DB]FLAG id: [t::DB]FLAG.ID, active: [t::DB]FLAG.ACTIVE }
              t::Pet: Relational { ~mainTable [t::DB]pet name: [t::DB]pet.name }
            )
            """;

    static final String QUERY = "|t::Person.all()->project([p|$p.name, p|$p.bicycles.id], ['n', 'b'])";

    /** The body's lets: the query, the mapping, the runtime, the row identifiers of PERSON 2 and 3, the generator. */
    static final String LETS = "let query = {" + QUERY + "};\n"
            + "let mapping = t::M;\n"
            + "let runtime = t::RT.runtimeValue;\n"
            + "let ids = ^meta::relational::testDataGeneration::TableRowIdentifiers(table ="
            + " meta::relational::testDataGeneration::getTable(t::DB, 'default', 'PERSON'), rowIdentifiers ="
            + " [^meta::relational::testDataGeneration::RowIdentifier(columnValuePairs = zip(['ID'], [2])),"
            + " ^meta::relational::testDataGeneration::RowIdentifier(columnValuePairs = zip(['ID'], [3]))]);\n"
            + "let testData = meta::relational::testDataGeneration::generateTestData($query, $mapping, $runtime, $ids,"
            + " [])->toOne();\n";

    /** The store, its data's tables as the harness makes them, and two runtimes on {@code backend}'s in-process
     *  database: the body's ({@code t::RT}) and another ({@code t::RT2}). */
    static String model(TestBackend backend) {
        return STORE + "\n###Connection\nRelationalDatabaseConnection t::C { store: t::DB; " + backend.connectionBody()
                + " }\n###Runtime\nRuntime t::RT { mappings: [t::M]; connections: [ t::DB: [ c0: t::C ] ]; }\n"
                + "Runtime t::RT2 { mappings: [t::M]; connections: [ t::DB: [ c1: t::C ] ]; }\n";
    }

    /** {@code body}, a lambda's text, typed as a test body. */
    static com.legend.TypedQuery typed(ModelContext ctx, String body) {
        com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(body);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof LambdaFunction lf && lf.parameters().isEmpty() ? lf.body() : List.of(parsed);
        return Compiler.queryResolved(ctx, Compiler.resolveQuery(statements,
                new com.legend.model.ImportScope(List.of()), ctx));
    }

    /** {@link #typed(ModelContext, String)} under the comparison setting of the door whose style {@code style} is,
     *  as that door types a body: one typed under one setting and planned in another's style is refused
     *  ({@code planner.PlanEnv.refuseAnothersSetting}; step 6B's slice 7). */
    static com.legend.TypedQuery typed(ModelContext ctx, String body, com.legend.database.PlanStyle style) {
        com.legend.compiler.spec.CrossTypeRule setting = com.legend.testing.Lean.settingOf(style);
        com.legend.TypedQuery typed = typed(ctx, body);
        return setting == com.legend.compiler.spec.LiteCrossTypeRule.INSTANCE ? typed : typed.comparing(setting);
    }
}
