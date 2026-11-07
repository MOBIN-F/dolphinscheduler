/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.dolphinscheduler.ai.seatunnel.lineage;

import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelLineageTest {

    private static List<List<ResolvedObject>> declared(ParsedJob job) {
        return job.sources().stream()
                .map(source -> source.objects().stream().map(ResolvedObject::of).collect(Collectors.toList()))
                .collect(Collectors.toList());
    }

    private static List<String> describe(List<Relation> relations) {
        return relations.stream().map(relation -> side(relation.source()) + " -> " + side(relation.sink()))
                .collect(Collectors.toList());
    }

    private static String side(LineageSide side) {
        return side.category() + "@" + side.address() + "/" + side.database() + "/" + side.object() + "["
                + side.mode() + "]";
    }

    @Test
    public void testKafkaTopicsToJdbcWithPlaceholder() {
        String config = "env { job.mode = \"STREAMING\" }\n"
                + "source {\n  Kafka {\n    bootstrap.servers = \"B2:9092, b1:9092\"\n"
                + "    topic = \"orders,refunds\"\n    consumer.group = \"etl-ds-1\"\n  }\n}\n"
                + "sink {\n  Jdbc {\n    url = \"jdbc:mysql://10.0.0.5/ods?useSSL=false\"\n"
                + "    user = \"etl\"\n    password = \"${stconn.mysql_ods.password}\"\n"
                + "    database = \"ods\"\n    table = \"kafka_${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertNull(job.error());
        Assertions.assertEquals(List.of(
                "KAFKA@b1:9092,b2:9092/null/orders[LITERAL] -> MYSQL@10.0.0.5:3306/ods/kafka_orders[LITERAL]",
                "KAFKA@b1:9092,b2:9092/null/refunds[LITERAL] -> MYSQL@10.0.0.5:3306/ods/kafka_refunds[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));
        Assertions.assertEquals("${stconn.mysql_ods.password}", job.sinks().get(0).options().get("password"));
    }

    @Test
    public void testKafkaPatternAndTableList() {
        ParsedJob pattern = SeatunnelLineageParser.parse("source { Kafka { bootstrap.servers = \"k:9092\"\n"
                + " topic = \"orders_.*\"\n pattern = true } }\nsink { Console {} }");
        DeclaredObject regex = pattern.sources().get(0).objects().get(0);
        Assertions.assertEquals(LineageMode.REGEX, regex.mode());
        Assertions.assertEquals("orders_.*", regex.pathRegex());
        Assertions.assertEquals("topic = orders_.*, pattern = true", regex.rule());

        ParsedJob tableList = SeatunnelLineageParser.parse("source { Kafka { bootstrap.servers = \"k:9092\"\n"
                + " table_list = [ { topic = \"a\" }, { topic = \"b_.*\", pattern = true } ] } }\nsink { Console {} }");
        List<DeclaredObject> objects = tableList.sources().get(0).objects();
        Assertions.assertEquals(2, objects.size());
        Assertions.assertEquals(LineageMode.LITERAL, objects.get(0).mode());
        Assertions.assertEquals(LineageMode.REGEX, objects.get(1).mode());
    }

    @Test
    public void testKafkaTablesConfigs() {
        ParsedJob job = SeatunnelLineageParser.parse("source {\n Kafka {\n"
                + "  bootstrap.servers = \"pc-1.example.cloud:9093\"\n"
                + "  consumer.group = \"data-ingestion\"\n"
                + "  kafka.config = {\n    security.protocol = \"SASL_SSL\"\n    sasl.mechanism = \"PLAIN\"\n"
                + "    sasl.jaas.config = \"org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\\\"u\\\" password=\\\"${stconn.kafka_dms_crm.sasl_password}\\\";\"\n  }\n"
                + "  plugin_output = \"withdraw_src\"\n"
                + "  tables_configs = [\n"
                + "   { topic = \"dms.crm.mo_vfsc_withdraw\", start_mode = \"earliest\", format = \"json\",\n"
                + "     schema = { table = \"crm_moneta_vfsc\", fields { data { id = \"bigint\" } } } },\n"
                + "   { topic = \"dms.crm.au_.*\", pattern = true, format = \"json\",\n"
                + "     schema = { table = \"crm_au_asic\", fields { data { id = \"bigint\" } } } }\n"
                + "  ]\n }\n}\nsink { Console { plugin_input = \"withdraw_src\" } }");
        PluginEnd source = job.sources().get(0);
        List<DeclaredObject> objects = source.objects();
        Assertions.assertEquals(2, objects.size());
        Assertions.assertEquals(LineageMode.LITERAL, objects.get(0).mode());
        Assertions.assertEquals("dms.crm.mo_vfsc_withdraw", objects.get(0).table().table());
        Assertions.assertEquals(LineageMode.REGEX, objects.get(1).mode());
        Assertions.assertEquals("dms.crm.au_.*", objects.get(1).pathRegex());
        Assertions.assertEquals("pc-1.example.cloud:9093", source.address());
        Assertions.assertEquals("data-ingestion", source.options().get("consumer.group"));
        Assertions.assertTrue(source.options().get("kafka.config.sasl.jaas.config")
                .contains("${stconn.kafka_dms_crm.sasl_password}"));

        // both lists
        ParsedJob both = SeatunnelLineageParser.parse("source { Kafka { bootstrap.servers = \"k:9092\"\n"
                + " tables_configs = [ { topic = \"a\" } ]\n table_list = [ { topic = \"b\" } ] } }\n"
                + "sink { Console {} }");
        Assertions.assertEquals(2, both.sources().get(0).objects().size());

        // no topic at all
        ParsedJob none = SeatunnelLineageParser.parse("source { Kafka { bootstrap.servers = \"k:9092\" } }\n"
                + "sink { Console {} }");
        Assertions.assertEquals(LineageMode.UNKNOWN, none.sources().get(0).objects().get(0).mode());
    }

    @Test
    public void testJdbcRegexExpandedToClickHouse() {
        String config = "source {\n  Jdbc {\n    url = \"jdbc:mysql://10.0.0.5:3306/shop\"\n"
                + "    use_regex = true\n    table_path = \"shop.order_.*\"\n  }\n}\n"
                + "sink {\n  Clickhouse {\n    host = \"ch1:8123,ch2:8123\"\n    database = \"dw\"\n"
                + "    table = \"${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        DeclaredObject regex = job.sources().get(0).objects().get(0);
        Assertions.assertEquals(LineageMode.REGEX, regex.mode());
        List<ResolvedObject> expanded = List.of(
                new ResolvedObject(new TableId("shop", null, "order_2024"), regex.rule(), LineageMode.REGEX, true,
                        false),
                new ResolvedObject(new TableId("shop", null, "order_item"), regex.rule(), LineageMode.REGEX, true,
                        true));
        List<Relation> relations = SeatunnelLineage.relations(job, List.of(expanded));
        Assertions.assertEquals(List.of(
                "MYSQL@10.0.0.5:3306/shop/order_2024[REGEX] -> CLICKHOUSE@ch1:8123,ch2:8123/dw/order_2024[LITERAL]",
                "MYSQL@10.0.0.5:3306/shop/order_item[REGEX] -> CLICKHOUSE@ch1:8123,ch2:8123/dw/order_item[LITERAL]"),
                describe(relations));
        Assertions.assertFalse(relations.get(0).stale());
        Assertions.assertTrue(relations.get(1).stale());
        Assertions.assertEquals("table_path = shop.order_.*, use_regex = true", relations.get(0).source().rule());
    }

    @Test
    public void testJdbcTableListAndPostgresSchema() {
        String config = "source {\n  Jdbc {\n    url = \"jdbc:postgresql://pg:5432/erp\"\n"
                + "    table_list = [ { table_path = \"erp.public.users\" }, { table_path = \"sales.orders\" } ]\n"
                + "  }\n}\nsink {\n  Jdbc {\n    url = \"jdbc:postgresql://pg2/dw\"\n"
                + "    table = \"ods.${schema_name}_${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertEquals(List.of(
                "POSTGRESQL@pg:5432/erp/public.users[LITERAL] -> POSTGRESQL@pg2:5432/dw/ods.public_users[LITERAL]",
                "POSTGRESQL@pg:5432/erp/sales.orders[LITERAL] -> POSTGRESQL@pg2:5432/dw/ods.sales_orders[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));
    }

    @Test
    public void testJdbcQueryWithJoin() {
        String config = "source {\n  Jdbc {\n    url = \"jdbc:mysql://db:3306/shop\"\n"
                + "    query = \"select o.id, u.name from shop.orders o join `crm`.`users` u on o.uid = u.id"
                + " where o.note <> 'from x' -- from y\"\n  }\n}\n"
                + "sink {\n  Jdbc {\n    url = \"jdbc:mysql://dw:3306/dw\"\n    table = \"${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        List<String> relations = describe(SeatunnelLineage.relations(job, declared(job)));
        Assertions.assertEquals(List.of(
                "MYSQL@db:3306/shop/orders[SQL] -> MYSQL@dw:3306/dw/${table_name}[UNKNOWN]",
                "MYSQL@db:3306/crm/users[SQL] -> MYSQL@dw:3306/dw/${table_name}[UNKNOWN]"), relations);
    }

    @Test
    public void testMysqlCdcTablesAndPatterns() {
        ParsedJob tables = SeatunnelLineageParser.parse("source { MySQL-CDC {\n"
                + " base-url = \"jdbc:mysql://cdc-db:3306/shop\"\n database-names = [\"shop\"]\n"
                + " table-names = [\"shop.orders\", \"shop.users\"] } }\n"
                + "sink { Jdbc { url = \"jdbc:mysql://dw:3306/dw\", table = \"${database_name}_${table_name}\" } }");
        Assertions.assertEquals(List.of(
                "MYSQL@cdc-db:3306/shop/orders[LITERAL] -> MYSQL@dw:3306/dw/shop_orders[LITERAL]",
                "MYSQL@cdc-db:3306/shop/users[LITERAL] -> MYSQL@dw:3306/dw/shop_users[LITERAL]"),
                describe(SeatunnelLineage.relations(tables, declared(tables))));

        ParsedJob pattern = SeatunnelLineageParser.parse("source { MySQL-CDC {\n"
                + " base-url = \"jdbc:mysql://cdc-db:3306\"\n database-pattern = \"shop_.*\"\n"
                + " table-pattern = \"shop_.*\\\\.order_.*\" } }\nsink { Console {} }");
        DeclaredObject regex = pattern.sources().get(0).objects().get(0);
        Assertions.assertEquals(LineageMode.REGEX, regex.mode());
        Assertions.assertEquals("shop_.*\\.order_.*", regex.pathRegex());
        Assertions.assertEquals("shop_.*", regex.databaseRegex());
        Assertions.assertEquals("MYSQL", pattern.sources().get(0).category());

        ParsedJob databases = SeatunnelLineageParser.parse("source { Postgres-CDC {\n"
                + " base-url = \"jdbc:postgresql://pg:5432/erp\"\n database-names = [\"erp\"] } }\nsink { Console {} }");
        DeclaredObject all = databases.sources().get(0).objects().get(0);
        Assertions.assertEquals(LineageMode.REGEX, all.mode());
        Assertions.assertTrue("erp.public.users".matches(all.pathRegex()));
        Assertions.assertEquals("POSTGRESQL", databases.sources().get(0).category());
    }

    @Test
    public void testTableTransforms() {
        String config = "source {\n  MySQL-CDC {\n    base-url = \"jdbc:mysql://db:3306/shop\"\n"
                + "    table-names = [\"shop.orders\", \"shop.tmp_x\", \"shop.users\"]\n"
                + "    plugin_output = \"cdc\"\n  }\n}\n"
                + "transform {\n  TableFilter {\n    plugin_input = \"cdc\"\n    plugin_output = \"kept\"\n"
                + "    table_pattern = \"tmp_.*\"\n    pattern_mode = \"EXCLUDE\"\n  }\n"
                + "  TableRename {\n    plugin_input = \"kept\"\n    plugin_output = \"renamed\"\n"
                + "    convert_case = \"UPPER\"\n    prefix = \"ODS_\"\n"
                + "    replacements_with_regex = [ { replace_from = \"orders\", replace_to = \"order_main\" } ]\n"
                + "  }\n}\n"
                + "sink {\n  Jdbc {\n    plugin_input = \"renamed\"\n    url = \"jdbc:postgresql://pg/dw\"\n"
                + "    table = \"ods.${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertEquals(List.of(
                "MYSQL@db:3306/shop/orders[LITERAL] -> POSTGRESQL@pg:5432/dw/ods.ODS_ORDER_MAIN[LITERAL]",
                "MYSQL@db:3306/shop/users[LITERAL] -> POSTGRESQL@pg:5432/dw/ods.ODS_USERS[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));
    }

    @Test
    public void testRoutingByLabels() {
        String config = "source {\n"
                + "  Kafka { bootstrap.servers = \"k:9092\", topic = \"a\", plugin_output = \"ka\" }\n"
                + "  Kafka { bootstrap.servers = \"k2:9092\", topic = \"b\", plugin_output = \"kb\" }\n}\n"
                + "sink {\n  Jdbc { plugin_input = \"ka\", url = \"jdbc:mysql://m1/db\", table = \"t_a\" }\n"
                + "  Jdbc { plugin_input = \"kb\", url = \"jdbc:mysql://m2/db\", table = \"t_b\" }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertEquals(2, job.sources().size(), "the blocks with the same name are kept");
        Assertions.assertEquals(List.of(
                "KAFKA@k:9092/null/a[LITERAL] -> MYSQL@m1:3306/db/t_a[LITERAL]",
                "KAFKA@k2:9092/null/b[LITERAL] -> MYSQL@m2:3306/db/t_b[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));
    }

    @Test
    public void testParametersAndOtherPlugins() {
        String config = "source {\n  Jdbc {\n    url = \"jdbc:mysql://${db_host}:3306/shop\"\n"
                + "    table_path = \"shop.orders_${bizdate}\"\n    password = \"${stconn.mysql.password}\"\n  }\n"
                + "  FakeSource { row.num = 10 }\n}\n"
                + "sink {\n  Console {}\n  Doris {\n    fenodes = \"fe1:8030\"\n    database = \"dw\"\n"
                + "    table = \"${table_name}\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertNull(job.error());
        DeclaredObject param = job.sources().get(0).objects().get(0);
        Assertions.assertEquals(LineageMode.PARAM, param.mode());
        Assertions.assertEquals("orders_${bizdate}", param.table().table());
        Assertions.assertEquals("${db_host}:3306", job.sources().get(0).address());
        Assertions.assertEquals("OTHER", job.sources().get(1).category());
        Assertions.assertEquals(LineageMode.UNKNOWN, job.sources().get(1).objects().get(0).mode());
        PluginEnd doris = job.sinks().get(1);
        Assertions.assertEquals("DORIS", doris.category());
        Assertions.assertEquals("fe1:8030", doris.address());
        List<String> relations = describe(SeatunnelLineage.relations(job, declared(job)));
        Assertions.assertTrue(relations.contains(
                "MYSQL@${db_host}:3306/shop/orders_${bizdate}[PARAM] -> OTHER@/null/Console[UNKNOWN]"),
                relations::toString);
        Assertions.assertTrue(relations.contains(
                "OTHER@/null/FakeSource[UNKNOWN] -> DORIS@fe1:8030/dw/${table_name}[UNKNOWN]"), relations::toString);
    }

    @Test
    public void testSyntaxError() {
        Assertions.assertNotNull(SeatunnelLineageParser.parse("source { Jdbc { url = ").error());
        Assertions.assertNotNull(SeatunnelLineageParser.parse("").error());
    }

    @Test
    public void testAddresses() {
        Assertions.assertEquals(new Addresses.JdbcUrl("MYSQL", "h1:3306,h2:3307", "db"),
                Addresses.parseJdbcUrl("jdbc:mysql://H2:3307,h1/db?x=1"));
        Assertions.assertEquals(new Addresses.JdbcUrl("ORACLE", "ora:1521", "orcl"),
                Addresses.parseJdbcUrl("jdbc:oracle:thin:@ora:1521:orcl"));
        Assertions.assertEquals(new Addresses.JdbcUrl("SQLSERVER", "ss:1433", "sales"),
                Addresses.parseJdbcUrl("jdbc:sqlserver://ss;databaseName=sales"));
        Assertions.assertEquals("b1:9092,b2:9092", Addresses.normalize("SASL_SSL://b2:9092, b1:9092,b1:9092", null));
    }

    @Test
    public void testWebSocketSource() {
        String config = "source {\n  WebSocket {\n    url = \"wss://data-stream.binance.vision:443/ws\"\n"
                + "    open_messages = [\"${stconn.ws.auth_message}\", "
                + "\"{\\\"method\\\":\\\"SUBSCRIBE\\\",\\\"params\\\":[\\\"btcusdt@trade\\\",\\\"ethusdt@trade\\\"]}\"]\n"
                + "    format = \"json\"\n  }\n}\n"
                + "sink {\n  Jdbc {\n    url = \"jdbc:mysql://m1:3306/ods\"\n    table = \"binance_trades\"\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertNull(job.error());
        Assertions.assertEquals("WEBSOCKET", job.sources().get(0).category());
        Assertions.assertEquals(List.of(
                "WEBSOCKET@data-stream.binance.vision:443/null/{\"method\":\"SUBSCRIBE\",\"params\":[\"btcusdt@trade\","
                        + "\"ethusdt@trade\"]}[LITERAL] -> MYSQL@m1:3306/ods/binance_trades[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));

        ParsedJob noMessage =
                SeatunnelLineageParser.parse("source { WebSocket { url = \"ws://feed.local:8080/stream\" } }"
                        + "\nsink { Console {} }");
        Assertions.assertEquals("/stream", noMessage.sources().get(0).objects().get(0).table().table());
        Assertions.assertEquals("feed.local:8080", noMessage.sources().get(0).address());
    }

    @Test
    public void testDatabricksSink() {
        String config =
                "source {\n  Jdbc {\n    url = \"jdbc:mysql://m1:3306/shop\"\n    table_path = \"shop.orders\"\n  }\n}\n"
                        + "sink {\n  Jdbc {\n    url = \"jdbc:databricks://dbc-1.cloud.databricks.com:443/default;transportMode=http;"
                        + "ssl=1;httpPath=/sql/1.0/warehouses/a;ConnCatalog=main;AuthMech=3;UID=token;"
                        + "PWD=${stconn.dbx.token}\"\n    database = \"main\"\n    table = \"ods.orders\"\n"
                        + "    generate_sink_sql = true\n  }\n}\n";
        ParsedJob job = SeatunnelLineageParser.parse(config);
        Assertions.assertNull(job.error());
        Assertions.assertEquals(List.of("MYSQL@m1:3306/shop/orders[LITERAL] -> "
                + "DATABRICKS@dbc-1.cloud.databricks.com:443/main/ods.orders[LITERAL]"),
                describe(SeatunnelLineage.relations(job, declared(job))));
    }
}
