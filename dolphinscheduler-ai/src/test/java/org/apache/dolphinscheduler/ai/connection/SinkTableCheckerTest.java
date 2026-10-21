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
        Assertions.assertEquals(4, wrong.size(), String.join("\n", wrong));
        has(wrong, "'id' is string but the column of dw.orders is INT");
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
        List<String> missing = errors(kafka("amount = double") + SINK, orders(""));
        Assertions.assertEquals(1, missing.size(), String.join("\n", missing));
        Assertions.assertTrue(missing.get(0).contains("'id' of dw.orders is not null and has no default"));
    }

    @Test
    public void testSqlAndFieldMapperTransforms() {
        String source = "source {\n  Kafka {\n    topic = \"orders\"\n    plugin_output = \"raw\"\n"
                + "    schema { fields { orderId = string, total = string, ts = string } }\n  }\n}\n";
        String sql = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    query = \"select cast(orderId as int) as id, CAST(total AS DECIMAL(10,2)) AS amount, "
                + "cast(ts as timestamp) as created_at from raw\"\n  }\n}\n";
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
        String filter = "source { Kafka { topic = t, plugin_output = a, schema { fields { extra = string } } } }\n"
                + "transform { Filter { plugin_input = a, plugin_output = b, include_fields = [extra] } }\n"
                + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"b\"");
        Assertions.assertEquals(List.of(), errors(filter, orders("")));
        // An expression without alias, a multi-table sink, an insert written by hand
        String expression = "source { Kafka { topic = t, plugin_output = a, schema { fields { extra = string } } } }"
                + "\ntransform { Sql { plugin_input = a, plugin_output = b, query = \"select upper(extra) from a\" } }\n"
                + SINK.replace("table = \"orders\"", "table = \"orders\"\n    plugin_input = \"b\"");
        Assertions.assertEquals(List.of(), errors(expression, orders("")));
        Assertions.assertEquals(List.of(), errors(kafka("extra = string")
                + SINK.replace("\"orders\"", "\"${table_name}\""), orders("")));
        Assertions.assertEquals(List.of(), errors(kafka("extra = string")
                + SINK.replace("generate_sink_sql = true", "query = \"insert into orders(note) values(?)\""),
                orders("")));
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
