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

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SinkSchemaHintTest {

    private static final SeatunnelConnection KAFKA = new SeatunnelConnection("kafka_dev", "Kafka",
            ConnectionType.KAFKA, Map.of("bootstrap.servers", "k:9092"), Map.of());
    private static final SeatunnelConnection MYSQL = new SeatunnelConnection("dw", "DW", ConnectionType.MYSQL,
            Map.of("host", "db", "port", "3306", "database", "dw", "username", "u"), Map.of("password", "p"));

    private static ConnectionSelection topic() {
        return new ConnectionSelection(Role.SOURCE, KAFKA, List.of("orders"), null, null, null,
                List.of(new ObjectDescription("orders", "json", List.of(
                        new DescribedField("id", "int", false, false, "12", null),
                        new DescribedField("Amount", "double", false, false, "12.5", null),
                        new DescribedField("ts", "bigint", false, false, "1730851200000",
                                "looks like epoch milliseconds"),
                        new DescribedField("paid", "int", false, false, "1", null),
                        new DescribedField("price", "string", false, false, "\"12.30\"", null),
                        new DescribedField("tags", "array<string>", true, false, null, null),
                        new DescribedField("data", "object", false, false, null, null),
                        new DescribedField("data.user", "string", false, false, "\"a\"", null),
                        new DescribedField("extra", "string", true, false, "\"x\"", null)),
                        null, "", List.of())));
    }

    private static ConnectionSelection table(String newTable) {
        return new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.orders"), newTable, null, null,
                List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", ""),
                        new DescribedField("amount", "DECIMAL(12,2)", true, false, "", ""),
                        new DescribedField("ts", "DATETIME", true, false, "", ""),
                        new DescribedField("paid", "TINYINT(1)", true, false, "", ""),
                        new DescribedField("price", "DECIMAL(10,2)", true, false, "", ""),
                        new DescribedField("tags", "VARCHAR(200)", true, false, "", ""),
                        new DescribedField("user", "VARCHAR(20)", true, false, "", "")), null, "", List.of())));
    }

    @Test
    public void testSchemaFromTheTable() {
        String hint = SinkSchemaHint.render(List.of(topic(), table(null)));
        Assertions.assertTrue(hint.contains("Source schema from the target table `dw.orders`"), hint);
        // the types of the columns, not the types of the messages
        Assertions.assertTrue(hint.contains("    id = \"bigint\"\n"), hint);
        Assertions.assertTrue(hint.contains("    Amount = \"decimal(12, 2)\"\n"), hint);
        Assertions.assertTrue(hint.contains("    price = \"decimal(10, 2)\"\n"), hint);
        Assertions.assertTrue(hint.contains("    tags = \"string\"\n"), hint);
        Assertions.assertTrue(hint.contains("Amount -> amount"), hint);
        // the values which the type of the column can not parse keep their type
        Assertions.assertTrue(hint.contains("    ts = \"bigint\"\n"), hint);
        Assertions.assertTrue(hint.contains("ts (epoch milliseconds): keep \"bigint\""), hint);
        // the conversions which are sure, the others are told to the user
        Assertions.assertTrue(hint.contains(
                "PARSEDATETIME(CONCAT(FROM_UNIXTIME(ts / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), '.', LPAD(CAST(MOD(ts, 1000) AS STRING), 3, '0')), 'yyyy-MM-dd HH:mm:ss.SSS') AS ts"),
                hint);
        Assertions.assertTrue(hint.contains("CAST(paid AS BOOLEAN) AS paid"), hint);
        Assertions.assertTrue(hint.contains("    paid = \"int\"\n"), hint);
        Assertions.assertTrue(hint.contains("paid (a number, not true / false)"), hint);
        // a nested field by the last part of its path
        Assertions.assertTrue(hint.contains("    data {\n      user = \"string\"\n    }\n"), hint);
        Assertions.assertTrue(hint.contains("data.`user` AS `user`") || hint.contains("data.user AS user"), hint);
        Assertions.assertTrue(hint.contains("not written: extra"), hint);
        Assertions.assertFalse(hint.contains("Columns without a field"), hint);
    }

    @Test
    public void testNestedMessages() {
        ConnectionSelection deals = new ConnectionSelection(Role.SOURCE, KAFKA, List.of("deals"), null, null, null,
                List.of(new ObjectDescription("deals", "json", List.of(
                        new DescribedField("Header", "object", false, false, null, null),
                        new DescribedField("Header.MsgId", "string", false, false, "\"eec4\"", null),
                        new DescribedField("Payload", "object", false, false, null, null),
                        new DescribedField("Payload.Deal", "int", false, false, "646230290", null),
                        new DescribedField("Payload.Login", "int", false, false, "35768142", null),
                        new DescribedField("Payload.Profit", "double", false, false, "280.0", null),
                        new DescribedField("Payload.Time", "bigint", false, false, "1793959452681",
                                "looks like epoch milliseconds"),
                        new DescribedField("Payload.RawApiData", "array<object>", false, false, null, null),
                        new DescribedField("Payload.RawApiData[*].Id", "int", false, false, "0", null)),
                        null, "", List.of())));
        ConnectionSelection table = new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.deals"), null, null, null,
                List.of(new ObjectDescription("dw.deals", "table", List.of(
                        new DescribedField("deal", "BIGINT", false, true, "", ""),
                        new DescribedField("login", "BIGINT", true, false, "", ""),
                        new DescribedField("profit", "DECIMAL(18,2)", true, false, "", ""),
                        new DescribedField("time", "DATETIME", true, false, "", ""),
                        new DescribedField("id", "INT", true, false, "", "")), null, "", List.of())));
        String hint = SinkSchemaHint.render(List.of(deals, table));
        Assertions.assertTrue(hint.contains("    Payload {\n      Deal = \"bigint\"\n      Login = \"bigint\"\n"
                + "      Profit = \"decimal(18, 2)\"\n      Time = \"bigint\"\n    }\n"), hint);
        Assertions.assertTrue(hint.contains("`SELECT Payload.Deal AS deal, Payload.Login AS login, "
                + "Payload.Profit AS profit, PARSEDATETIME(CONCAT(FROM_UNIXTIME(Payload.`Time` / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), '.', LPAD(CAST(MOD(Payload.`Time`, 1000) AS STRING), 3, '0')), 'yyyy-MM-dd HH:mm:ss.SSS') AS `time` FROM"),
                hint);
        Assertions.assertTrue(hint.contains("Payload.Time (epoch milliseconds): keep \"bigint\""), hint);
        Assertions.assertTrue(hint.contains("can not CAST a string AS TIMESTAMP"), hint);
        // a field in an array is not a column
        Assertions.assertTrue(hint.contains("Columns without a field of the same name: id INT"), hint);
        Assertions.assertTrue(hint.contains("not written: Header"), hint);
    }

    @Test
    public void testTimesWithATimeZone() {
        ConnectionSelection accounts = new ConnectionSelection(Role.SOURCE, KAFKA, List.of("accounts"), null, null,
                null, List.of(new ObjectDescription("accounts", "json", List.of(
                        new DescribedField("Login", "int", false, false, "900000", null),
                        new DescribedField("Registration", "string", false, false, "\"2026-10-06T12:32:04Z\"",
                                "looks like timestamp with time zone (ISO 8601): declare it string")),
                        null, "", List.of())));
        ConnectionSelection table = new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.accounts"), null, null,
                null, List.of(new ObjectDescription("dw.accounts", "table", List.of(
                        new DescribedField("login", "BIGINT", false, true, "", ""),
                        new DescribedField("registration", "DATETIME", true, false, "", "")), null, "", List.of())));
        String hint = SinkSchemaHint.render(List.of(accounts, table));
        Assertions.assertTrue(hint.contains("    Registration = \"string\"\n"), hint);
        Assertions.assertTrue(hint.contains("Registration (values with a time zone): keep \"string\""), hint);
        Assertions.assertTrue(hint.contains("PARSEDATETIME(LEFT(REPLACE(Registration, 'T', ' '), 19), "
                + "'yyyy-MM-dd HH:mm:ss') AS registration"), hint);
    }

    @Test
    public void testIngestionDatetime() {
        ConnectionSelection withIngestion = new ConnectionSelection(Role.SINK, MYSQL, List.of("dw.orders"), null, null,
                null, List.of(new ObjectDescription("dw.orders", "table", List.of(
                        new DescribedField("id", "BIGINT", false, true, "", ""),
                        new DescribedField("ingestion_datetime", "DATETIME", true, false, "", "")),
                        null, "", List.of())));
        String hint = SinkSchemaHint.render(List.of(topic(), withIngestion));
        Assertions.assertTrue(hint.contains("NOW() AS ingestion_datetime FROM"), hint);
        Assertions.assertFalse(hint.contains("ingestion_datetime DATETIME"), hint);
        Assertions.assertFalse(hint.contains("    ingestion_datetime ="), hint);
    }

    @Test
    public void testNoSchemaWithoutAnExistingTable() {
        Assertions.assertEquals("", SinkSchemaHint.render(List.of(topic(), table("orders_new"))));
        Assertions.assertEquals("", SinkSchemaHint.render(List.of(table(null))));
        ConnectionSelection jdbc = new ConnectionSelection(Role.SOURCE, MYSQL, List.of("dw.src"), null, null, null,
                List.of(new ObjectDescription("dw.src", "table", List.of(
                        new DescribedField("id", "INT", false, true, "", "")), null, "", List.of())));
        Assertions.assertEquals("", SinkSchemaHint.render(List.of(jdbc, table(null))));
    }

    @Test
    public void testConflicts() {
        DescribedField text = new DescribedField("v", "string", false, false, "\"abc\"", null);
        DescribedField numeric = new DescribedField("v", "string", false, false, "\"42\"", "numeric string");
        DescribedField fraction = new DescribedField("v", "double", false, false, "1.5", null);
        DescribedField column = new DescribedField("v", "INT", true, false, "", "");
        Assertions.assertEquals("text values", SinkSchemaHint.conflict(text, column, "int"));
        Assertions.assertNull(SinkSchemaHint.conflict(numeric, column, "int"));
        Assertions.assertEquals("numbers with a fraction", SinkSchemaHint.conflict(fraction, column, "int"));
        Assertions.assertNull(SinkSchemaHint.conflict(text,
                new DescribedField("v", "TEXT", true, false, "", ""), "string"));
    }
}
