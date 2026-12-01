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

package org.apache.dolphinscheduler.ai.connection;

import org.apache.dolphinscheduler.ai.connection.ConnectionType.Role;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationIssue;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SinkTableCheckerTest {

    private static final SeatunnelConnection MYSQL = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
            Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));

    /**
     * id INT NOT NULL, amount DECIMAL(10,2), created_at DATETIME, note VARCHAR(50), flag INT NOT NULL DEFAULT 0
     */
    private static ConnectionSelection orders(String newTable) {
        ObjectDescription table = new ObjectDescription("dw.orders", "table", List.of(
                new DescribedField("id", "INT", false, true, "", ""),
                new DescribedField("amount", "DECIMAL(10,2)", true, false, "", ""),
                new DescribedField("created_at", "DATETIME", true, false, "", ""),
                new DescribedField("note", "VARCHAR(50)", true, false, "", ""),
                new DescribedField("flag", "INT", false, false, "", "", true)), null, "", List.of());
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.orders"), newTable, null, null,
                List.of(table));
    }

    private static final String SINK = "sink {\n  Jdbc {\n    url = \"jdbc:mysql://db:3306/dw\"\n"
            + "    password = \"${stconn.dw.password}\"\n    generate_sink_sql = true\n    database = \"dw\"\n"
            + "    table = \"orders\"\n  }\n}";

    private static String kafka(String fields) {
        return "env { job.mode = \"BATCH\" }\nsource {\n  Kafka {\n    topic = \"orders\"\n    format = json\n"
                + "    schema { fields { " + fields + " } }\n  }\n}\n";
    }

    private static List<String> errors(String config, ConnectionSelection... selections) {
        return SinkTableChecker.check(config, List.of(selections)).stream().map(ValidationIssue::toString)
                .collect(Collectors.toList());
    }

    private static void has(List<String> issues, String text) {
        Assertions.assertTrue(issues.stream().anyMatch(issue -> issue.contains(text)), String.join("\n", issues));
    }

    @Test
    public void testKafkaSchemaFollowsTheTable() {
        Assertions.assertEquals(List.of(), errors(kafka(
                "id = int, amount = \"decimal(10, 2)\", created_at = timestamp, note = string") + SINK, orders("")));
        List<String> wrong = errors(kafka(
                "id = string, amount = double, created_at = string, Note = string, extra = string") + SINK,
                orders(null));
        // The fields of the schema are not ordered
        Assertions.assertEquals(5, wrong.size(), String.join("\n", wrong));
        has(wrong, "'id' is string but the column of dw.orders is INT: write \"int\" in the source schema");
        has(wrong, "'amount' is double but the column of dw.orders is DECIMAL(10,2): write \"decimal(10, 2)\"");
        has(wrong, "'created_at' is string");
        has(wrong, "exact name of the column 'note'");
        has(wrong, "'extra' is not a column of dw.orders");
    }

    @Test
    public void testColumnsSchema() {
        String columns = "env { job.mode = \"BATCH\" }\nsource {\n  Kafka {\n    topic = \"orders\"\n"
                + "    schema { columns = [{ name = id, type = int, nullable = false }, "
                + "{ name = note, type = string, columnLength = 50 }, { name = extra, type = string }] }\n  }\n}\n";
        List<String> issues = errors(columns + SINK, orders(""));
        Assertions.assertEquals(1, issues.size(), String.join("\n", issues));
        has(issues, "'extra' is not a column of dw.orders");
    }

    @Test
    public void testRequiredColumn() {
        // flag has a default, id has not
        List<String> missing = errors(kafka("amount = \"decimal(10, 2)\"") + SINK, orders(""));
        Assertions.assertEquals(1, missing.size(), String.join("\n", missing));
        Assertions.assertTrue(missing.get(0).contains("'id' of dw.orders is not null and has no default"));
    }

    @Test
    public void testSqlAndFieldMapperTransforms() {
        String source = "source {\n  Kafka {\n    topic = \"orders\"\n    plugin_output = \"raw\"\n"
                + "    schema { fields { orderId = string, total = string, ts = string } }\n  }\n}\n";
        String sql = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    query = \"select cast(orderId as int) as id, CAST(total AS DECIMAL(10,2)) AS amount, "
                + "parsedatetime(ts, 'yyyy-MM-dd HH:mm:ss') as created_at from raw\"\n  }\n}\n";
        String sink = SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"rows\"");
        Assertions.assertEquals(List.of(), errors(source + sql + sink, orders("")));
        // Renamed only: the types of the messages are kept
        String renamed = sql.replace("cast(orderId as int) as id", "orderId as id");
        Assertions.assertEquals(1, errors(source + renamed + sink, orders("")).size());

        String mapper = "transform {\n  FieldMapper {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    field_mapper { orderId = id }\n  }\n}\n";
        List<String> mapped = errors(source + mapper + sink, orders(""));
        Assertions.assertEquals(1, mapped.size(), String.join("\n", mapped));
        Assertions.assertTrue(mapped.get(0).contains("'id' is string"), mapped.get(0));
    }

    @Test
    public void testJdbcSourceTable() {
        ObjectDescription users = new ObjectDescription("shop.orders", "table", List.of(
                new DescribedField("id", "BIGINT", false, true, "", ""),
                new DescribedField("amount", "DECIMAL(12,2)", true, false, "", ""),
                new DescribedField("created_at", "TIMESTAMP", true, false, "", "")), null, "", List.of());
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, MYSQL, List.of("shop.orders"), null, null,
                null, List.of(users));
        String config = "source { Jdbc { url = \"jdbc:mysql://m:3306/shop\", table_path = \"shop.orders\" } }\n"
                + SINK;
        Assertions.assertEquals(List.of(), errors(config, source, orders("")));
        String query = "source { Jdbc { url = \"jdbc:mysql://m:3306/shop\", "
                + "query = \"select id, amount, created_at as created from shop.orders\" } }\n" + SINK;
        List<String> renamed = errors(query, source, orders(""));
        Assertions.assertEquals(1, renamed.size(), String.join("\n", renamed));
        Assertions.assertTrue(renamed.get(0).contains("'created' is not a column"), renamed.get(0));
    }

    @Test
    public void testSaveModes() {
        String config = kafka("id = int") + SINK.replace("table = \"orders\"",
                "table = \"orders\"\n    schema_save_mode = \"RECREATE_SCHEMA\"\n    data_save_mode = \"DROP_DATA\"");
        List<String> modes = errors(config, orders(""));
        Assertions.assertEquals(2, modes.size(), String.join("\n", modes));
        Assertions.assertTrue(modes.get(0).contains("RECREATE_SCHEMA drops it"));
        Assertions.assertTrue(modes.get(1).contains("DROP_DATA deletes its rows"));
    }

    @Test
    public void testNotChecked() {
        String wrong = kafka("extra = string") + SINK;
        // A new table is created from the source fields
        Assertions.assertEquals(List.of(), errors(wrong, orders("orders_new")));
        // An unknown transform
        String jsonPath = "source { Kafka { topic = t, plugin_output = a, schema { fields { extra = string } } } }\n"
                + "transform { JsonPath { plugin_input = a, plugin_output = b, columns = [] } }\n"
                + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"b\"");
        Assertions.assertEquals(List.of(), errors(jsonPath, orders("")));
        // An expression without alias, a multi-table sink, an insert written by hand
        String expression = "source { Kafka { topic = t, plugin_output = a, schema { fields { extra = string } } } }"
                + "\ntransform { Sql { plugin_input = a, plugin_output = b, query = \"select upper(extra) from a\" } }\n"
                + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"b\"");
        Assertions.assertEquals(List.of(), errors(expression, orders("")));
        Assertions.assertEquals(List.of(), errors(kafka("extra = string")
                + SINK.replace("\"orders\"", "\"${table_name}\""), orders("")));
        // an insert written by hand: the columns are not checked, the field is written to note by its position
        List<String> insert = errors(kafka("extra = string")
                + SINK.replace("generate_sink_sql = true", "query = \"insert into orders(note) values(?)\""),
                orders(""));
        Assertions.assertEquals(1, insert.size(), String.join("\n", insert));
        has(insert, "WARNING");
        has(insert, "by their position, some names differ: extra -> note");
    }

    /**
     * The job of the user: two topics with a nested schema, the name of the table as metadata, a Sql transform, the
     * tables merged into one existing PostgreSQL table
     */
    private static final SeatunnelConnection PG =
            new SeatunnelConnection("tacnode", "Tacnode", ConnectionType.POSTGRESQL,
                    Map.of("host", "pg", "port", "5432", "database", "poc", "username", "u"), Map.of("password", "p"));

    private static ConnectionSelection withdraw() {
        ObjectDescription table = new ObjectDescription("public.ods_withdraw", "table", List.of(
                new DescribedField("id", "int8", false, true, "", ""),
                new DescribedField("source_server", "varchar(32)", false, true, "", ""),
                new DescribedField("withdraw_amount", "numeric(18,6)", true, false, "", ""),
                new DescribedField("commit_timestamp", "timestamp", true, false, "", ""),
                new DescribedField("schema_name", "varchar(64)", true, false, "", "")), null, "", List.of());
        return new ConnectionSelection(Role.SINK, PG, List.of("public.ods_withdraw"), null, null, null,
                List.of(table));
    }

    private static String withdrawJob(String select) {
        String schema = "schema = { table = \"%s\", fields { data { id = \"bigint\", withdraw_amount = \"string\" }, "
                + "metadata { \"schema-name\" = \"string\", \"commit-timestamp\" = \"string\" } } }";
        return "env { job.mode = \"STREAMING\" }\n"
                + "source {\n  Kafka {\n    bootstrap.servers = \"k:9093\"\n    plugin_output = \"withdraw_src\"\n"
                + "    tables_configs = [\n"
                + "      { topic = \"dms.vfsc\", format = \"json\", " + String.format(schema, "crm_vfsc") + " },\n"
                + "      { topic = \"dms.asic\", format = \"json\", " + String.format(schema, "crm_asic") + " }\n"
                + "    ]\n  }\n}\n"
                + "transform {\n"
                + "  Metadata { plugin_input = \"withdraw_src\", plugin_output = \"withdraw_meta\", "
                + "metadata_fields { Table = src_table } }\n"
                + "  Sql { plugin_input = \"withdraw_meta\", plugin_output = \"withdraw_sql\", query = \"\"\"" + select
                + " FROM withdraw_meta\"\"\" }\n"
                + "  TableMerge { plugin_input = \"withdraw_sql\", plugin_output = \"withdraw_out\", table = \"ods\" }\n"
                + "}\n"
                + "sink {\n  Jdbc {\n    plugin_input = \"withdraw_out\"\n    url = \"jdbc:postgresql://pg:5432/poc\"\n"
                + "    generate_sink_sql = true\n    database = \"poc\"\n    table = \"public.ods_withdraw\"\n"
                + "    primary_keys = [\"id\", \"source_server\"]\n  }\n}";
    }

    private static final String WITHDRAW_SELECT = "SELECT data.id AS id, "
            + "CASE WHEN src_table = 'crm_vfsc' THEN 'vfsc' ELSE 'asic' END AS source_server, "
            + "CAST(data.withdraw_amount AS DECIMAL(18, 6)) AS withdraw_amount, "
            + "PARSEDATETIME(metadata.`commit-timestamp`, 'yyyy-MM-dd HH:mm:ss') AS commit_timestamp, "
            + "metadata.`schema-name` AS schema_name";

    @Test
    public void testTheJobOfTheUserIsChecked() {
        Assertions.assertEquals(List.of(), errors(withdrawJob(WITHDRAW_SELECT), withdraw()));

        // a field which is not a column, through Metadata, Sql and TableMerge
        has(errors(withdrawJob(WITHDRAW_SELECT.replace("AS schema_name", "AS schema")), withdraw()),
                "the field 'schema' is not a column of public.ods_withdraw");
        // the type of a nested field: a string written to a numeric column
        has(errors(withdrawJob(WITHDRAW_SELECT.replace(
                "CAST(data.withdraw_amount AS DECIMAL(18, 6)) AS withdraw_amount",
                "data.withdraw_amount AS withdraw_amount")), withdraw()),
                "'withdraw_amount' is string but the column of public.ods_withdraw is numeric(18,6)");
        // a not null column without default is missing
        has(errors(withdrawJob(WITHDRAW_SELECT.replace("data.id AS id, ", "")), withdraw()),
                "the column 'id' of public.ods_withdraw is not null");
        // the primary key of the table
        has(errors(withdrawJob(WITHDRAW_SELECT).replace("[\"id\", \"source_server\"]", "[\"id\"]"), withdraw()),
                "primary_keys must be the primary key of the table public.ods_withdraw: [id, source_server]");
    }

    @Test
    public void testTheTransformsKeepingOrChangingTheFields() {
        String source = "source { Kafka { topic = t, plugin_output = a, schema { fields { id = int, note = string, "
                + "extra = string } } } }\n";
        String sink = SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"b\"");
        // Filter
        Assertions.assertEquals(List.of(), errors(source
                + "transform { Filter { plugin_input = a, plugin_output = b, include_fields = [id, note] } }\n" + sink,
                orders("")));
        has(errors(source + "transform { Filter { plugin_input = a, plugin_output = b, exclude_fields = [note] } }\n"
                + sink, orders("")), "'extra' is not a column");
        // Copy and the transforms keeping the fields
        has(errors(source + "transform { Copy { plugin_input = a, plugin_output = c, fields { copied = note } }\n"
                + "  FilterRowKind { plugin_input = c, plugin_output = b, exclude_kinds = [\"DELETE\"] } }\n" + sink,
                orders("")), "'copied' is not a column");
        // Metadata: a known type
        has(errors("source { Kafka { topic = t, plugin_output = a, schema { fields { id = int } } } }\n"
                + "transform { Metadata { plugin_input = a, plugin_output = b, metadata_fields { Table = flag } } }\n"
                + sink, orders("")), "'flag' is string but the column of dw.orders is INT");
        // several inputs with the same fields, or not
        String two = "source { Kafka { topic = t, plugin_output = a, schema { fields { id = int, extra = string } } }\n"
                + "  Kafka { topic = u, plugin_output = c, schema { fields { id = int, extra = string } } } }\n";
        has(errors(two + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = [a, c]"),
                orders("")), "'extra' is not a column");
        String different =
                two.replace("Kafka { topic = u, plugin_output = c, schema { fields { id = int, extra = string",
                        "Kafka { topic = u, plugin_output = c, schema { fields { id = int, other = string");
        Assertions.assertEquals(List.of(), errors(different
                + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = [a, c]"), orders("")));
    }

    @Test
    public void testMultiTableSources() {
        String tables = "source { Kafka { plugin_output = a, tables_configs = [ "
                + "{ topic = t1, schema = { fields { id = int, extra = string } } }, "
                + "{ topic = t2, schema = { fields { id = int, extra = string } } } ] } }\n";
        String sink = SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = a");
        has(errors(tables + sink, orders("")), "'extra' is not a column");
        // tables with other fields: not known
        Assertions.assertEquals(List.of(), errors(tables.replace("{ topic = t2, schema = { fields { id = int, extra",
                "{ topic = t2, schema = { fields { id = int, other") + sink, orders("")));
        // table_list of Kafka
        has(errors(tables.replace("tables_configs", "table_list") + sink, orders("")), "'extra' is not a column");
    }

    @Test
    public void testNestedFieldsAndPaths() {
        List<SinkTableChecker.Field> input = List.of(new SinkTableChecker.Field("data", "row", List.of(
                new SinkTableChecker.Field("id", "bigint"))),
                new SinkTableChecker.Field("metadata", "row", List.of(
                        new SinkTableChecker.Field("commit-timestamp", "string"))));
        List<SinkTableChecker.Field> fields = SinkTableChecker.selectList(
                "select data.id, t.data.id as id2, metadata.`commit-timestamp` as ts, x.unknown as u from t", input);
        Assertions.assertEquals("id", fields.get(0).name());
        Assertions.assertEquals("bigint", fields.get(0).type());
        Assertions.assertEquals("bigint", fields.get(1).type());
        Assertions.assertEquals("string", fields.get(2).type());
        Assertions.assertNull(fields.get(3).type());
    }

    @Test
    public void testNarrowerDecimals() {
        Assertions.assertTrue(SinkTableChecker.narrower("DECIMAL(10,2)", "decimal(18, 6)"));
        Assertions.assertTrue(SinkTableChecker.narrower("numeric(18,2)", "decimal(18, 6)"));
        Assertions.assertFalse(SinkTableChecker.narrower("numeric(18,6)", "decimal(18, 6)"));
        Assertions.assertFalse(SinkTableChecker.narrower("numeric(20,8)", "decimal(18, 6)"));
        Assertions.assertFalse(SinkTableChecker.narrower("numeric", "decimal(18, 6)"));
        List<String> issues = errors(kafka("id = int, amount = \"decimal(18, 6)\"") + SINK, orders(""));
        // a type written in the schema must be the schema type of the column
        has(issues, "ERROR");
        has(issues, "'amount' is decimal(18, 6) but the column of dw.orders is DECIMAL(10,2) (larger values "
                + "overflow or the decimals are cut): write \"decimal(10, 2)\"");
    }

    /**
     * id BIGINT, amount DECIMAL(12,4), paid TINYINT(1), created_at DATETIME(3), day DATE
     */
    private static ConnectionSelection events() {
        ObjectDescription table = new ObjectDescription("dw.events", "table", List.of(
                new DescribedField("id", "BIGINT", false, true, "", ""),
                new DescribedField("amount", "DECIMAL(12,4)", true, false, "", ""),
                new DescribedField("paid", "TINYINT(1)", true, false, "", ""),
                new DescribedField("created_at", "DATETIME(3)", true, false, "", ""),
                new DescribedField("day", "DATE", true, false, "", "")), null, "", List.of());
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.events"), null, null, null, List.of(table));
    }

    private static final String EVENTS_SINK = SINK.replace("table = \"orders\"", "table = \"events\"");

    @Test
    public void testKafkaSchemaTypesAreTheColumnTypes() {
        Assertions.assertEquals(List.of(), errors(kafka("id = bigint, amount = \"decimal(12, 4)\", paid = boolean, "
                + "created_at = timestamp, day = date") + EVENTS_SINK, events()));
        // the types guessed from the messages: compatible, but not the types of the columns
        List<String> guessed = errors(kafka("id = int, amount = double, paid = boolean, created_at = timestamp, "
                + "day = date") + EVENTS_SINK, events());
        Assertions.assertEquals(2, guessed.size(), String.join("\n", guessed));
        has(guessed, "'id' is int but the column of dw.events is BIGINT: write \"bigint\" (the schema type");
        has(guessed, "'amount' is double but the column of dw.events is DECIMAL(12,4): write \"decimal(12, 4)\"");
        // a date string is written to a DATETIME column by the sink
        Assertions.assertEquals(List.of(), errors(kafka("id = bigint, amount = \"decimal(12, 4)\", paid = boolean, "
                + "created_at = date, day = date") + EVENTS_SINK, events()));
        // schema.columns
        String columns = "env { job.mode = \"BATCH\" }\nsource {\n  Kafka {\n    topic = \"e\"\n    format = json\n"
                + "    schema { columns = [{ name = id, type = int }, { name = amount, type = \"decimal(12,4)\" }] }\n"
                + "  }\n}\n";
        List<String> fromColumns = errors(columns + EVENTS_SINK, events());
        Assertions.assertEquals(1, fromColumns.size(), String.join("\n", fromColumns));
        has(fromColumns, "'id' is int");
    }

    @Test
    public void testDeclaredTypeThroughTransforms() {
        String source = "source {\n  Kafka {\n    topic = \"e\"\n    plugin_output = \"raw\"\n"
                + "    schema { fields { eventId = int, amount = \"decimal(12, 4)\" } }\n  }\n}\n";
        String sink = EVENTS_SINK.replace("table = \"events\"", "table = \"events\"\n    plugin_input = \"rows\"");
        String mapper = "transform {\n  FieldMapper {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    field_mapper { eventId = id, amount = amount }\n  }\n}\n";
        List<String> mapped = errors(source + mapper + sink, events());
        Assertions.assertEquals(1, mapped.size(), String.join("\n", mapped));
        has(mapped, "'id' is int but the column of dw.events is BIGINT");
        // CAST: the type of the CAST is the type of the column
        String sql = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    query = \"select cast(eventId as int) as id, amount from raw\"\n  }\n}\n";
        has(errors(source + sql + sink, events()), "'id' is int but the column of dw.events is BIGINT");
        Assertions.assertEquals(List.of(), errors(source + sql.replace("as int", "as bigint") + sink, events()));
    }

    @Test
    public void testNestedSchemaThroughSql() {
        String source = "source {\n  Kafka {\n    topic = \"deals\"\n    plugin_output = \"raw\"\n    format = json\n"
                + "    schema { fields { Payload { Deal = bigint, Profit = \"decimal(12, 4)\" } } }\n  }\n}\n";
        String sql = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    query = \"SELECT Payload.Deal AS id, Payload.Profit AS amount FROM raw\"\n  }\n}\n";
        String sink = EVENTS_SINK.replace("table = \"events\"", "table = \"events\"\n    plugin_input = \"rows\"");
        Assertions.assertEquals(List.of(), errors(source + sql + sink, events()));
        List<String> guessed = errors(source.replace("Deal = bigint", "Deal = int") + sql + sink, events());
        Assertions.assertEquals(1, guessed.size(), String.join("\n", guessed));
        has(guessed, "'id' is int but the column of dw.events is BIGINT: write \"bigint\"");
    }

    private static String kafkaSql(String fields, String query) {
        return "env { job.mode = \"STREAMING\" }\nsource {\n  Kafka {\n    topic = \"e\"\n    plugin_output = \"raw\"\n"
                + "    format = json\n    schema { fields { " + fields + " } }\n  }\n}\n"
                + "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n    query = \"\"\""
                + query
                + "\"\"\"\n  }\n}\n"
                + EVENTS_SINK.replace("table = \"events\"", "table = \"events\"\n    plugin_input = \"rows\"");
    }

    @Test
    public void testUnsupportedCasts() {
        // the error of the job: Unsupported CAST FROM STRING AS type: TIMESTAMP
        List<String> issues = errors(kafkaSql("id = bigint, ts = string",
                "SELECT id, CAST(ts AS TIMESTAMP) AS created_at FROM raw"), events());
        has(issues, "ERROR");
        has(issues, "CAST(ts AS TIMESTAMP): the Sql transform of SeaTunnel can not CAST STRING AS TIMESTAMP, use "
                + "PARSEDATETIME(ts, 'yyyy-MM-dd HH:mm:ss')");
        Assertions.assertEquals(List.of(), errors(kafkaSql("id = bigint, ts = string",
                "SELECT id, PARSEDATETIME(ts, 'yyyy-MM-dd HH:mm:ss') AS created_at FROM raw"), events()));
        // the conversion of the user, epoch milliseconds in UTC
        Assertions.assertEquals(List.of(), errors(kafkaSql("id = bigint, Payload { Time = bigint }",
                "SELECT id, PARSEDATETIME(FROM_UNIXTIME(Payload.`Time` / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), "
                        + "'yyyy-MM-dd HH:mm:ss') AS `created_at` FROM raw"),
                events()));
        // a double AS an integer, a DECIMAL without the scale
        has(errors(kafkaSql("id = double", "SELECT CAST(id AS BIGINT) AS id FROM raw"), events()),
                "CAST(id AS BIGINT): the Sql transform of SeaTunnel can not CAST DOUBLE AS BIGINT");
        has(errors(kafkaSql("id = bigint, amount = string",
                "SELECT id, CAST(amount AS DECIMAL(12)) AS amount FROM raw"), events()),
                "use CAST(amount AS DECIMAL(12, 0))");
        // nested casts which work
        Assertions.assertEquals(List.of(), errors(kafkaSql("id = bigint, amount = \"decimal(12, 4)\"",
                "SELECT id, CAST(CAST(amount AS STRING) AS DECIMAL(12, 4)) AS amount FROM raw"), events()));
        // without a selected connection: a literal
        has(errors("env { job.mode = \"BATCH\" }\nsource { FakeSource { plugin_output = \"t\" } }\n"
                + "transform { Sql { plugin_input = \"t\", query = \"select CAST('2024-01-01' AS DATE) AS d from t\" } }"
                + "\nsink { Console { plugin_input = \"t\" } }"), "can not CAST STRING AS DATE");
    }

    @Test
    public void testCastOfEpochDependsOnTheServer() {
        List<String> issues = errors(kafkaSql("id = bigint, ts = bigint",
                "SELECT id, CAST(ts AS TIMESTAMP) AS created_at FROM raw"), events());
        Assertions.assertEquals(1, issues.size(), String.join("\n", issues));
        has(issues, "WARNING");
        has(issues,
                "time zone of the SeaTunnel server: use PARSEDATETIME(CONCAT(FROM_UNIXTIME(ts / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), '.', LPAD(CAST(MOD(ts, 1000) AS STRING), 3, '0')), 'yyyy-MM-dd HH:mm:ss.SSS')");
        // the sampled values are epoch seconds
        SeatunnelConnection kafka = new SeatunnelConnection("k", "K", ConnectionType.KAFKA,
                Map.of("bootstrap.servers", "k:9092"), Map.of());
        ConnectionSelection topic = new ConnectionSelection(Role.SOURCE, kafka, List.of("e"), null, null, null,
                List.of(new ObjectDescription("e", "json", List.of(
                        new DescribedField("ts", "int", false, false, "1730851200", "looks like epoch seconds")),
                        null, "", List.of())));
        has(errors(kafkaSql("id = bigint, ts = bigint", "SELECT id, CAST(ts AS TIMESTAMP) AS created_at FROM raw"),
                topic, events()),
                "the values are epoch seconds (the result is in 1970): use "
                        + "PARSEDATETIME(FROM_UNIXTIME(ts, 'yyyy-MM-dd HH:mm:ss', 'UTC')");
        // epoch nanoseconds: the conversion in their precision
        ConnectionSelection nanos = new ConnectionSelection(Role.SOURCE, kafka, List.of("e"), null, null, null,
                List.of(new ObjectDescription("e", "json", List.of(
                        new DescribedField("ts", "bigint", false, false, "1793952252681123456",
                                "looks like epoch nanoseconds")),
                        null, "", List.of())));
        List<String> nanoIssues = errors(kafkaSql("id = bigint, ts = bigint",
                "SELECT id, CAST(ts AS TIMESTAMP) AS created_at FROM raw"), nanos, events());
        has(nanoIssues, "the values are epoch nanoseconds (the result is far in the future)");
        has(nanoIssues, "LPAD(CAST(MOD(ts, 1000000000) AS STRING), 9, '0')), 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS')");
    }

    @Test
    public void testConversionInTheMessage() {
        // a string into a DATETIME column straight from the source
        has(errors(kafka("id = bigint, created_at = string") + EVENTS_SINK, events()),
                "convert it in a Sql transform: PARSEDATETIME(created_at, 'yyyy-MM-dd HH:mm:ss') AS created_at");
    }

    private static ConnectionSelection accounts() {
        SeatunnelConnection kafka = new SeatunnelConnection("k", "K", ConnectionType.KAFKA,
                Map.of("bootstrap.servers", "k:9092"), Map.of());
        return new ConnectionSelection(Role.SOURCE, kafka, List.of("accounts"), null, null, null,
                List.of(new ObjectDescription("accounts", "json", List.of(
                        new DescribedField("data", "object", false, false, null, null),
                        new DescribedField("data.Login", "int", false, false, "900000", null),
                        new DescribedField("data.Registration", "string", false, false, "\"2026-10-06T12:32:04Z\"",
                                "looks like timestamp with time zone (ISO 8601): declare it string"),
                        new DescribedField("data.Created", "string", false, false, "\"2026-10-06 12:32:04\"",
                                "looks like timestamp yyyy-MM-dd HH:mm:ss"),
                        new DescribedField("data.Updated", "string", false, false, "\"2026-10-06\"",
                                "mixed formats")),
                        null, "", List.of())));
    }

    private static String accountsConfig(String fields) {
        return "env { job.mode = \"STREAMING\" }\nsource {\n  Kafka {\n    topic = \"accounts\"\n"
                + "    plugin_output = \"raw\"\n    format = json\n    schema { fields { data { " + fields
                + " } } }\n  }\n}\nsink { Console { plugin_input = \"raw\" } }";
    }

    @Test
    public void testTimesWithATimeZone() {
        // the job failed: Text '2026-10-06T12:32:04Z' could not be parsed, unparsed text found at index 19
        List<String> issues = errors(accountsConfig("Login = int, Registration = timestamp"), accounts());
        Assertions.assertEquals(1, issues.size(), String.join("\n", issues));
        has(issues, "ERROR");
        has(issues, "the values of 'data.Registration' have a time zone");
        has(issues, "declare it \"string\" in the schema and convert it in a Sql transform: "
                + "PARSEDATETIME(LEFT(REPLACE(data.Registration, 'T', ' '), 19), 'yyyy-MM-dd HH:mm:ss') "
                + "AS Registration");
        // declared string: nothing
        Assertions.assertEquals(List.of(), errors(accountsConfig("Login = int, Registration = string"),
                accounts()));
        // a timestamp without a time zone is parsed by SeaTunnel
        Assertions.assertEquals(List.of(), errors(accountsConfig("Created = timestamp"), accounts()));
        // several formats
        has(errors(accountsConfig("Updated = date"), accounts()), "the values of 'data.Updated' have several formats");
        // without the samples: not guessed
        Assertions.assertEquals(List.of(), errors(accountsConfig("Registration = timestamp")));
    }

    /**
     * id BIGINT, amount DECIMAL(12,4), ingestion_datetime DATETIME
     */
    private static ConnectionSelection ingested() {
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.events"), null, null, null,
                List.of(new ObjectDescription("dw.events", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", ""),
                        new DescribedField("amount", "DECIMAL(12,4)", true, false, "", ""),
                        new DescribedField("ingestion_datetime", "DATETIME", true, false, "", "")),
                        null, "", List.of())));
    }

    @Test
    public void testIngestionDatetime() {
        // not written: the time of the write is added by the job
        List<String> missing = errors(kafka("id = bigint, amount = \"decimal(12, 4)\"") + EVENTS_SINK, ingested());
        has(missing, "the table dw.events has the column ingestion_datetime, the time of the write: add NOW() AS "
                + "ingestion_datetime to the Sql transform");
        // SELECT *, NOW() AS ingestion_datetime
        String withNow = kafkaSql("id = bigint, amount = \"decimal(12, 4)\"",
                "SELECT *, NOW() AS ingestion_datetime FROM raw");
        Assertions.assertEquals(List.of(), errors(withNow, ingested()));
        // a custom query: the column with its ?
        String custom = withNow.replace("generate_sink_sql = true", "query = \"insert into events (id, amount) "
                + "values (?, ?)\"");
        has(errors(custom, ingested()), "and the column with its ? to the INSERT of the query");
        String withColumn = withNow.replace("generate_sink_sql = true", "query = \"insert into events (id, amount, "
                + "ingestion_datetime) values (?, ?, ?)\"");
        Assertions.assertEquals(List.of(), errors(withColumn, ingested()).stream()
                .filter(issue -> issue.contains("ingestion_datetime")).collect(Collectors.toList()));
        // the field mapping: computed by the transform
        FieldLineage.ColumnMapping column = SinkTableChecker.lineage(withNow, List.of(ingested())).sinks().get(0)
                .columns().stream().filter(item -> item.column().equals("ingestion_datetime")).findFirst()
                .orElseThrow();
        Assertions.assertEquals(FieldLineage.Status.CONVERTED, column.status());
        Assertions.assertNull(column.source());
        Assertions.assertEquals("NOW()", column.steps().get(0).expression());
        Assertions.assertEquals("timestamp", column.fieldType());
    }

    @Test
    public void testJdbcSourceTypesAreNotChecked() {
        SeatunnelConnection pg = new SeatunnelConnection("pg", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "p", "port", "5432", "database", "src", "username", "u"), Map.of("password", "p"));
        ConnectionSelection source = new ConnectionSelection(Role.SOURCE, pg, List.of("public.events"), null, null,
                null, List.of(new ObjectDescription("public.events", "table", List.of(
                        new DescribedField("id", "int4", false, true, "", ""),
                        new DescribedField("amount", "float8", true, false, "", "")), null, "", List.of())));
        String config = "env { job.mode = \"BATCH\" }\nsource {\n  Jdbc {\n    url = \"jdbc:postgresql://p:5432/src\"\n"
                + "    table_path = \"src.public.events\"\n  }\n}\n" + EVENTS_SINK;
        Assertions.assertEquals(List.of(), errors(config, source, events()));
    }

    @Test
    public void testFamilies() {
        Assertions.assertEquals(SinkTableChecker.Family.BOOLEAN, SinkTableChecker.family("BIT", true));
        Assertions.assertEquals(SinkTableChecker.Family.INTEGER, SinkTableChecker.family("INT UNSIGNED", true));
        Assertions.assertEquals(SinkTableChecker.Family.TIMESTAMP,
                SinkTableChecker.family("Nullable(DateTime64(3))", true));
        Assertions.assertEquals(SinkTableChecker.Family.STRING,
                SinkTableChecker.family("LowCardinality(String)", true));
        Assertions.assertEquals(SinkTableChecker.Family.DECIMAL, SinkTableChecker.family("numeric(10,2)", true));
        Assertions.assertNull(SinkTableChecker.family("interval", true));
        Assertions.assertTrue(SinkTableChecker.compatible(SinkTableChecker.Family.INTEGER,
                SinkTableChecker.Family.DECIMAL));
        Assertions.assertFalse(SinkTableChecker.compatible(SinkTableChecker.Family.STRING,
                SinkTableChecker.Family.INTEGER));
        Assertions.assertFalse(SinkTableChecker.compatible(SinkTableChecker.Family.TIMESTAMP,
                SinkTableChecker.Family.DATE));
    }
}
