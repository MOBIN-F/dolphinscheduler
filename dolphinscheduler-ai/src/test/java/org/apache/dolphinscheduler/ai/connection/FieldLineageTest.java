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
import org.apache.dolphinscheduler.ai.connection.FieldLineage.ColumnMapping;
import org.apache.dolphinscheduler.ai.connection.FieldLineage.SinkLineage;
import org.apache.dolphinscheduler.ai.connection.FieldLineage.Status;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FieldLineageTest {

    private static final SeatunnelConnection KAFKA = new SeatunnelConnection("k", "K", ConnectionType.KAFKA,
            Map.of("bootstrap.servers", "k:9092"), Map.of());
    private static final SeatunnelConnection MYSQL = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
            Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));

    private static ConnectionSelection deals() {
        return new ConnectionSelection(Role.SOURCE, KAFKA, List.of("deals"), null, null, null,
                List.of(new ObjectDescription("deals", "json", List.of(
                        new DescribedField("Header", "object", false, false, null, null),
                        new DescribedField("Header.MsgId", "string", false, false, "\"e\"", null),
                        new DescribedField("Payload", "object", false, false, null, null),
                        new DescribedField("Payload.Deal", "int", false, false, "1", null),
                        new DescribedField("Payload.Time", "bigint", false, false, "1793959452681",
                                "looks like epoch milliseconds"),
                        new DescribedField("Payload.Comment", "string", false, false, "\"c\"", null),
                        new DescribedField("Payload.RawApiData", "array<object>", false, false, null, null),
                        new DescribedField("Payload.RawApiData[*].Id", "int", false, false, "0", null)),
                        null, "", List.of())));
    }

    /**
     * deal BIGINT PK, time DATETIME, login BIGINT NOT NULL, remark VARCHAR NULL
     */
    private static ConnectionSelection table() {
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.deals"), null, null, null,
                List.of(new ObjectDescription("dw.deals", "table", List.of(
                        new DescribedField("deal", "BIGINT", false, true, "", ""),
                        new DescribedField("time", "DATETIME", true, false, "", ""),
                        new DescribedField("login", "BIGINT", false, false, "", ""),
                        new DescribedField("remark", "VARCHAR(50)", true, false, "", "")), null, "", List.of())));
    }

    private static final String SOURCE = "env { job.mode = \"STREAMING\" }\nsource {\n  Kafka {\n"
            + "    topic = \"deals\"\n    plugin_output = \"raw\"\n    format = json\n"
            + "    schema { fields { Payload { Deal = bigint, Time = bigint, Comment = string } } }\n  }\n}\n";

    private static String config(String transform) {
        return SOURCE + transform
                + "sink {\n  Jdbc {\n    plugin_input = \"rows\"\n    url = \"jdbc:mysql://db:3306/dw\"\n"
                + "    generate_sink_sql = true\n    database = \"dw\"\n    table = \"deals\"\n  }\n}\n";
    }

    private static final String SQL = "transform {\n  Sql {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
            + "    query = \"\"\"SELECT Payload.Deal AS deal, PARSEDATETIME(FROM_UNIXTIME(Payload.`Time` / 1000, "
            + "'yyyy-MM-dd HH:mm:ss', 'UTC'), 'yyyy-MM-dd HH:mm:ss') AS `time` FROM raw\"\"\"\n  }\n}\n";

    private static Map<String, ColumnMapping> byColumn(SinkLineage sink) {
        // a column no field writes and a field without a column may have the same name
        return sink.columns().stream().collect(Collectors.toMap(ColumnMapping::column, column -> column,
                (first, second) -> first));
    }

    @Test
    public void testColumnsOfAnExistingTable() {
        FieldLineage lineage = SinkTableChecker.lineage(config(SQL), List.of(deals(), table()));
        Assertions.assertEquals(List.of(), lineage.notes());
        SinkLineage sink = lineage.sinks().get(0);
        Assertions.assertTrue(sink.known());
        Assertions.assertTrue(sink.existingTable());
        Assertions.assertEquals("deals", sink.table());
        // the columns of the table in their order
        Assertions.assertEquals(List.of("deal", "time", "login", "remark"),
                sink.columns().stream().map(ColumnMapping::column).collect(Collectors.toList()));
        Map<String, ColumnMapping> columns = byColumn(sink);

        ColumnMapping deal = columns.get("deal");
        Assertions.assertEquals("Payload.Deal", deal.source().path());
        Assertions.assertEquals("Kafka", deal.source().plugin());
        Assertions.assertEquals("bigint", deal.source().type());
        Assertions.assertEquals("rename", deal.steps().get(0).kind());
        Assertions.assertEquals(Status.CONVERTED, deal.status());
        Assertions.assertTrue(deal.primaryKey());

        ColumnMapping time = columns.get("time");
        Assertions.assertEquals("Payload.Time", time.source().path());
        Assertions.assertEquals("convert", time.steps().get(0).kind());
        Assertions.assertEquals("Sql", time.steps().get(0).plugin());
        Assertions.assertTrue(time.steps().get(0).expression().startsWith("PARSEDATETIME(FROM_UNIXTIME"));
        Assertions.assertEquals("timestamp", time.fieldType());
        Assertions.assertEquals(Status.CONVERTED, time.status());
        Assertions.assertEquals("timestamp", time.schemaType());

        Assertions.assertEquals(Status.MISSING_REQUIRED, columns.get("login").status());
        Assertions.assertNull(columns.get("login").source());
        Assertions.assertEquals(Status.MISSING_OPTIONAL, columns.get("remark").status());

        // the source fields no column gets: from the schema and from the sampled messages
        List<String> unwritten = sink.unwritten().stream().map(FieldLineage.SourceField::path)
                .collect(Collectors.toList());
        Assertions.assertTrue(unwritten.contains("Payload.Comment"), unwritten.toString());
        Assertions.assertTrue(unwritten.contains("Header.MsgId"), unwritten.toString());
        Assertions.assertFalse(unwritten.contains("Payload.Deal"), unwritten.toString());
        Assertions.assertFalse(unwritten.stream().anyMatch(path -> path.contains("[")), unwritten.toString());
    }

    @Test
    public void testTypesWhichDoNotFit() {
        String sql = SQL.replace("PARSEDATETIME(FROM_UNIXTIME(Payload.`Time` / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), "
                + "'yyyy-MM-dd HH:mm:ss')", "Payload.Comment").replace("Payload.Deal AS deal",
                        "CAST(Payload.Deal AS INT) AS deal, Payload.Comment AS extra");
        Map<String, ColumnMapping> columns = byColumn(SinkTableChecker.lineage(config(sql),
                List.of(deals(), table())).sinks().get(0));
        // string into DATETIME: the conversion to use
        ColumnMapping time = columns.get("time");
        Assertions.assertEquals(Status.TYPE_MISMATCH, time.status());
        Assertions.assertTrue(time.message().contains("PARSEDATETIME(Payload.`Comment`, 'yyyy-MM-dd HH:mm:ss')"),
                time.message());
        // a CAST to another type than the schema type of the column
        ColumnMapping deal = columns.get("deal");
        Assertions.assertEquals(Status.TYPE_MISMATCH, deal.status());
        Assertions.assertEquals("Payload.Deal", deal.source().path());
        Assertions.assertTrue(deal.message().contains("\"bigint\""), deal.message());
        // a field which is not a column
        Assertions.assertEquals(Status.NOT_A_COLUMN, columns.get("extra").status());
    }

    @Test
    public void testFieldsWhichCanNotBeDerived() {
        String jsonPath = "transform {\n  JsonPath {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    columns = [{ src_field = \"Payload\", path = \"$.Deal\", dest_field = \"deal\" }]\n  }\n}\n";
        FieldLineage lineage = SinkTableChecker.lineage(config(jsonPath), List.of(deals(), table()));
        SinkLineage sink = lineage.sinks().get(0);
        Assertions.assertFalse(sink.known());
        Assertions.assertTrue(lineage.notes().get(0).contains("the transform JsonPath"), lineage.notes().toString());
        // the columns are listed, their source is not known
        Assertions.assertEquals(4, sink.columns().size());
        Assertions.assertTrue(sink.columns().stream().allMatch(column -> column.status() == Status.UNKNOWN));
        Assertions.assertEquals(List.of(), sink.unwritten());
        // an incomplete config
        Assertions.assertEquals(List.of("no sink found in the config"),
                SinkTableChecker.lineage("source { Kafka { topic = ", List.of()).notes());
    }

    private static String mt4() throws Exception {
        try (java.io.InputStream in = FieldLineageTest.class.getResourceAsStream("/lineage/mt4-trades.conf")) {
            return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    private static final java.util.Set<String> TIMES = java.util.Set.of("close_time", "close_time_utc",
            "expiration_time", "expiration_utc", "open_time", "open_time_utc", "time", "time_utc", "commit_timestamp");
    private static final java.util.Set<String> INTS = java.util.Set.of("server_id", "cmd", "digits",
            "gw_close_price", "gw_open_price", "gw_volume", "mode", "reason", "state");
    private static final java.util.Set<String> BIGINTS = java.util.Set.of("order", "login", "close_timestamp",
            "close_timestamp_utc", "expiration_timestamp", "expiration_timestamp_utc", "gw_order", "magic",
            "open_timestamp", "open_timestamp_utc", "timestamp", "timestamp_utc", "volume");
    private static final java.util.Set<String> STRINGS = java.util.Set.of("api_data", "comment", "conv_rates",
            "conv_reserv", "symbol", "operation");

    /**
     * The table of the INSERT, a PostgreSQL table
     */
    private static ConnectionSelection trades(String config) {
        SinkTableChecker.Insert insert = SinkTableChecker.parseInsert(config.substring(config.indexOf("INSERT")));
        SeatunnelConnection pg = new SeatunnelConnection("tacnode_dev", "PG", ConnectionType.POSTGRESQL,
                Map.of("host", "pg", "port", "5432", "database", "schema_evolution", "username", "u"),
                Map.of("password", "p"));
        List<DescribedField> columns = insert.columns().stream().map(name -> new DescribedField(name,
                TIMES.contains(name) ? "timestamp"
                        : INTS.contains(name) ? "int4"
                                : BIGINTS.contains(name) ? "int8"
                                        : STRINGS.contains(name) ? "varchar" : "float8",
                !name.equals("server_id") && !name.equals("order"),
                name.equals("server_id") || name.equals("order"), "", "")).collect(Collectors.toList());
        return new ConnectionSelection(Role.SINK, pg, List.of("public.mt4_trades_test_1029"), null, null, null,
                List.of(new ObjectDescription("public.mt4_trades_test_1029", "table", columns, null, "", List.of())));
    }

    @Test
    public void testCustomQueryBindsByPosition() throws Exception {
        String config = mt4();
        SinkTableChecker.Insert insert = SinkTableChecker.parseInsert(config.substring(config.indexOf("INSERT")));
        Assertions.assertEquals("public.mt4_trades_test_1029", insert.table());
        Assertions.assertEquals(56, insert.columns().size());
        Assertions.assertEquals("order", insert.columns().get(1));
        Assertions.assertEquals(56, insert.values().size());

        FieldLineage lineage = SinkTableChecker.lineage(config, List.of(trades(config)));
        Assertions.assertEquals(List.of(), lineage.notes());
        SinkLineage sink = lineage.sinks().get(0);
        Assertions.assertTrue(sink.known());
        Assertions.assertTrue(sink.existingTable());
        Assertions.assertEquals("positional", sink.binding());
        Assertions.assertEquals("public.mt4_trades_test_1029", sink.table());
        Assertions.assertEquals(56, sink.columns().size());
        // every column is written, the types fit
        Assertions.assertEquals(List.of(), sink.columns().stream()
                .filter(column -> column.status() != Status.OK && column.status() != Status.CONVERTED)
                .map(column -> column.column() + " " + column.status() + " " + column.message())
                .collect(Collectors.toList()));
        Map<String, ColumnMapping> columns = byColumn(sink);
        ColumnMapping order = columns.get("order");
        Assertions.assertEquals("payload.order", order.source().path());
        Assertions.assertEquals(List.of("rename", "bind"),
                order.steps().stream().map(FieldLineage.Step::kind).collect(Collectors.toList()));
        Assertions.assertEquals("?2", order.steps().get(1).expression());
        Assertions.assertEquals("Jdbc", order.steps().get(1).plugin());
        // a string of FROM_UNIXTIME into a timestamp column: converted by PostgreSQL
        ColumnMapping closeTime = columns.get("close_time");
        Assertions.assertEquals("payload.close_time", closeTime.source().path());
        Assertions.assertEquals(Status.CONVERTED, closeTime.status());
        Assertions.assertTrue(closeTime.message().contains("stringtype=unspecified"), closeTime.message());
        Assertions.assertEquals("header.operation", columns.get("operation").source().path());
        Assertions.assertEquals("header.server_id", columns.get("server_id").source().path());
        // the source fields no column gets
        Assertions.assertEquals(List.of("header.source"), sink.unwritten().stream()
                .map(FieldLineage.SourceField::path).collect(Collectors.toList()));
        // the checks of the custom query
        Assertions.assertEquals(List.of(), SinkTableChecker.check(config, List.of(trades(config))).stream()
                .map(Object::toString).filter(issue -> issue.contains("query") || issue.contains("position"))
                .collect(Collectors.toList()));
    }

    @Test
    public void testCustomQueryMistakes() throws Exception {
        String config = mt4();
        // one ? less: the last field has no parameter
        String fewer = config.replace("?, ?, ?, ?\n    )", "?, ?, ?\n    )");
        SinkLineage sink = SinkTableChecker.lineage(fewer, List.of(trades(config))).sinks().get(0);
        ColumnMapping operation = sink.columns().stream()
                .filter(column -> column.column().equals("operation") && column.status() == Status.NOT_A_COLUMN)
                .findFirst().orElseThrow();
        Assertions.assertEquals("header.operation", operation.source().path());
        Assertions.assertTrue(operation.message().contains("no ? of the query"), operation.message());
        List<String> issues = SinkTableChecker.check(fewer, List.of()).stream().map(Object::toString)
                .collect(Collectors.toList());
        Assertions.assertTrue(issues.stream().anyMatch(issue -> issue.startsWith("ERROR")
                && issue.contains("the query has 55 ? but 56 fields reach the sink")), String.join("\n", issues));
        // two columns swapped: written by their position
        String swapped = config.replace("server_id, \"order\", login,", "\"order\", server_id, login,");
        ColumnMapping moved = byColumn(SinkTableChecker.lineage(swapped, List.of(trades(swapped))).sinks().get(0))
                .get("order");
        Assertions.assertEquals("header.server_id", moved.source().path());
        // an int into the int8 column as well: the type first, both in the message
        Assertions.assertEquals(Status.TYPE_MISMATCH, moved.status());
        Assertions.assertTrue(moved.message().contains("by its position"), moved.message());
        // the same types: the names only
        String names = config.replace("server_id, \"order\", login,", "server_id, login, \"order\",");
        ColumnMapping login = byColumn(SinkTableChecker.lineage(names, List.of(trades(names))).sinks().get(0))
                .get("login");
        Assertions.assertEquals("payload.order", login.source().path());
        Assertions.assertEquals(Status.NAME_MISMATCH, login.status());
        Assertions.assertTrue(login.message().contains("the field 'order' is written to the column 'login'"),
                login.message());
        Assertions.assertTrue(SinkTableChecker.check(swapped, List.of()).stream().map(Object::toString)
                .anyMatch(issue -> issue.startsWith("WARNING") && issue.contains("server_id -> order")));
        // a named parameter which is not a field
        String named = SOURCE + SQL + "sink {\n  Jdbc {\n    plugin_input = \"rows\"\n"
                + "    url = \"jdbc:mysql://db:3306/dw\"\n    query = \"insert into deals (deal, t) values (:deal, :times)\"\n"
                + "  }\n}\n";
        Assertions.assertTrue(SinkTableChecker.check(named, List.of()).stream().map(Object::toString)
                .anyMatch(issue -> issue.contains("the parameters :times of the query are not fields")));
        SinkLineage namedSink = SinkTableChecker.lineage(named, List.of()).sinks().get(0);
        Assertions.assertEquals("named", namedSink.binding());
        Assertions.assertEquals(Status.MISSING_REQUIRED, byColumn(namedSink).get("t").status());
        Assertions.assertEquals("Payload.Deal", byColumn(namedSink).get("deal").source().path());
    }

    @Test
    public void testTableToReadAndDefaults() throws Exception {
        // the connection and the table of a custom query, to read the structure of the table
        SinkLineage custom = SinkTableChecker.lineage(mt4(), List.of()).sinks().get(0);
        Assertions.assertFalse(custom.existingTable());
        Assertions.assertEquals("tacnode_dev", custom.connection());
        Assertions.assertEquals("public.mt4_trades_test_1029", custom.object());
        // generate_sink_sql: the database and the table
        String sink = config(SQL).replace("url = \"jdbc:mysql://db:3306/dw\"",
                "url = \"jdbc:mysql://db:3306/dw\"\n    password = \"${stconn.dw.password}\"");
        SinkLineage generated = SinkTableChecker.lineage(sink, List.of()).sinks().get(0);
        Assertions.assertEquals("dw", generated.connection());
        Assertions.assertEquals("dw.deals", generated.object());
        Assertions.assertNull(SinkTableChecker.lineage(config(SQL), List.of()).sinks().get(0).connection());
        // a column with a default is usually not written, a nullable one gets NULL, a not null one fails the job
        ConnectionSelection withDefaults = new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.deals"), null, null,
                null, List.of(new ObjectDescription("dw.deals", "table", List.of(
                        new DescribedField("deal", "BIGINT", false, true, "", ""),
                        new DescribedField("time", "DATETIME", true, false, "", ""),
                        new DescribedField("id", "BIGINT", false, false, "", "", true),
                        new DescribedField("created_at", "DATETIME", true, false, "", "", true),
                        new DescribedField("remark", "VARCHAR(50)", true, false, "", ""),
                        new DescribedField("login", "BIGINT", false, false, "", "")), null, "", List.of())));
        Map<String, ColumnMapping> columns = byColumn(SinkTableChecker.lineage(config(SQL),
                List.of(deals(), withDefaults)).sinks().get(0));
        Assertions.assertEquals(List.of("deal", "time", "id", "created_at", "remark", "login"),
                SinkTableChecker.lineage(config(SQL), List.of(deals(), withDefaults)).sinks().get(0).columns()
                        .stream().map(ColumnMapping::column).collect(Collectors.toList()));
        Assertions.assertEquals(Status.DEFAULTED, columns.get("id").status());
        Assertions.assertEquals(Status.DEFAULTED, columns.get("created_at").status());
        Assertions.assertEquals(Status.MISSING_OPTIONAL, columns.get("remark").status());
        Assertions.assertEquals(Status.MISSING_REQUIRED, columns.get("login").status());
    }

    @Test
    public void testSinkWithoutAKnownTable() {
        // a new table: the fields reaching the sink
        SinkLineage sink = SinkTableChecker.lineage(config(SQL), List.of(deals())).sinks().get(0);
        Assertions.assertFalse(sink.existingTable());
        Assertions.assertEquals(List.of("deal", "time"),
                sink.columns().stream().map(ColumnMapping::column).collect(Collectors.toList()));
        Assertions.assertEquals(Status.CONVERTED, sink.columns().get(1).status());
        Assertions.assertEquals("Payload.Time", sink.columns().get(1).source().path());
        // straight from the source, a field mapper
        String mapper = "transform {\n  FieldMapper {\n    plugin_input = \"raw\"\n    plugin_output = \"rows\"\n"
                + "    field_mapper { Payload = payload }\n  }\n}\n";
        SinkLineage mapped = SinkTableChecker.lineage(config(mapper), List.of()).sinks().get(0);
        Assertions.assertEquals("payload", mapped.columns().get(0).column());
        Assertions.assertEquals("rename", mapped.columns().get(0).steps().get(0).kind());
        Assertions.assertEquals("FieldMapper", mapped.columns().get(0).steps().get(0).plugin());
        Assertions.assertEquals(List.of(), mapped.unwritten());
    }
}
