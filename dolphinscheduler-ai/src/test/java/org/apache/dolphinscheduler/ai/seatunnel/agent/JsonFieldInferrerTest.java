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

package org.apache.dolphinscheduler.ai.seatunnel.agent;

import org.apache.dolphinscheduler.ai.connection.DescribedField;

import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;

public class JsonFieldInferrerTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** A Kafka message with an array of 8 objects, more than the sampled messages */
    static final String DEAL = "{\"Header\":{\"MsgId\":\"eec49c41-f3cf-4c08-b059-222ca7a187ed\",\"MsgType\":\"Deal\","
            + "\"Operation\":0,\"ServerId\":111,\"Source\":\"UltimaMarkets-Live 1\",\"Timestamp\":1793952252681,"
            + "\"Version\":\"3.0.*.*\"},\"Payload\":{\"Action\":2,\"Comment\":\"CC Deposit-Bridger.APP\","
            + "\"Commission\":0.0,\"Deal\":646230290,\"Dealer\":1592,\"ExternalID\":\"FCPTSUB773819948213170177\","
            + "\"Login\":35768142,\"Profit\":280.0,\"RawApiData\":[" + "{\"AppId\":0,\"Id\":0,\"Value\":0},".repeat(7)
            + "{\"AppId\":0,\"Id\":0,\"Value\":0}],\"Symbol\":\"\",\"Time\":1793959452681,"
            + "\"TimeUtc\":1793952252681,\"Volume\":0}}";

    private static Map<String, DescribedField> fields(JsonFieldInferrer.RecordSchema schema) {
        return schema.fields().stream().collect(Collectors.toMap(DescribedField::name, Function.identity()));
    }

    @Test
    public void testMessagesAreTheRecords() throws Exception {
        ArrayNode messages = MAPPER.createArrayNode();
        for (int i = 0; i < 5; i++) {
            messages.add(MAPPER.readTree(DEAL));
        }
        JsonFieldInferrer.RecordSchema schema = JsonFieldInferrer.records(messages);
        Assertions.assertEquals("$", schema.recordPath());
        Map<String, DescribedField> fields = fields(schema);
        Assertions.assertEquals("string", fields.get("Header.MsgId").type(), fields.keySet().toString());
        Assertions.assertEquals("int", fields.get("Payload.Deal").type());
        Assertions.assertEquals("bigint", fields.get("Payload.Time").type());
        Assertions.assertEquals("looks like epoch milliseconds", fields.get("Payload.Time").note());
        Assertions.assertEquals("double", fields.get("Payload.Profit").type());
        Assertions.assertEquals("array<object>", fields.get("Payload.RawApiData").type());
        Assertions.assertTrue(fields.containsKey("Payload.RawApiData[*].AppId"));
        Assertions.assertFalse(fields.containsKey("AppId"));
    }

    /** A Kafka message with times with a time zone, the job failed with them declared as timestamp */
    static final String ACCOUNT = "{\"data\":{\"Login\":900000,\"Timestamp\":1.3438685752573725E+17,"
            + "\"Group\":\"TESR\\\\TESR_FINLYNC_USD\",\"Registration\":\"2026-10-06T12:32:04Z\","
            + "\"LastAccess\":\"2026-11-09T10:15:51Z\",\"Balance\":-640575.07,\"Color\":4278190080,"
            + "\"ApiData\":\"[]\"}}";

    @Test
    public void testTimesWithATimeZone() throws Exception {
        ArrayNode messages = MAPPER.createArrayNode();
        messages.add(MAPPER.readTree(ACCOUNT));
        Map<String, DescribedField> fields = fields(JsonFieldInferrer.records(messages));
        DescribedField registration = fields.get("data.Registration");
        Assertions.assertEquals("string", registration.type());
        Assertions.assertTrue(registration.note().contains("timestamp with time zone"), registration.note());
        Assertions.assertTrue(registration.note().contains("declare it string"), registration.note());
        Assertions.assertEquals("double", fields.get("data.Timestamp").type());
        Assertions.assertEquals("bigint", fields.get("data.Color").type());
    }

    @Test
    public void testOutermostRecordArray() throws Exception {
        // more items in an order than orders: the orders are the records
        String items = "{\"sku\":\"a\"},".repeat(9) + "{\"sku\":\"b\"}";
        JsonNode response = MAPPER.readTree("{\"code\":0,\"data\":[{\"id\":1,\"items\":[" + items + "]},"
                + "{\"id\":2,\"items\":[" + items + "]}]}");
        JsonFieldInferrer.RecordSchema schema = JsonFieldInferrer.records(response);
        Assertions.assertEquals("$.data", schema.recordPath());
        Assertions.assertTrue(fields(schema).containsKey("id"));
        Assertions.assertTrue(fields(schema).containsKey("items[*].sku"));
        // a JSON array of records
        JsonNode array = MAPPER.readTree("[{\"id\":1,\"items\":[" + items + "]}]");
        Assertions.assertEquals("$", JsonFieldInferrer.records(array).recordPath());
        // two arrays side by side: the largest
        JsonNode sides = MAPPER.readTree("{\"a\":[{\"x\":1}],\"b\":[{\"y\":1},{\"y\":2}]}");
        Assertions.assertEquals("$.b", JsonFieldInferrer.records(sides).recordPath());
    }

    @Test
    public void testPrecisionOfTheSamples() throws Exception {
        ArrayNode messages = MAPPER.createArrayNode();
        messages.add(MAPPER.readTree("{\"s\":1793952252,\"ms\":1793952252681,\"us\":1793952252681123,"
                + "\"ns\":1793952252681123456,\"t6\":\"2026-10-06 12:32:04.123456\","
                + "\"t9\":\"2026-10-06T12:32:04.123456789\",\"z9\":\"2026-10-06T12:32:04.123456789Z\","
                + "\"z0\":\"2026-10-06T12:32:04+08:00\"}"));
        Map<String, DescribedField> fields = fields(JsonFieldInferrer.records(messages));
        Assertions.assertEquals("looks like epoch seconds", fields.get("s").note());
        Assertions.assertEquals("looks like epoch milliseconds", fields.get("ms").note());
        Assertions.assertEquals("looks like epoch microseconds", fields.get("us").note());
        Assertions.assertEquals("looks like epoch nanoseconds", fields.get("ns").note());
        Assertions.assertEquals("bigint", fields.get("ns").type());
        Assertions.assertEquals("looks like timestamp yyyy-MM-dd HH:mm:ss.SSSSSS", fields.get("t6").note());
        Assertions.assertEquals("looks like timestamp yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", fields.get("t9").note());
        Assertions.assertTrue(fields.get("z9").note().startsWith(
                "looks like timestamp with time zone (ISO 8601) yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS: declare it string"),
                fields.get("z9").note());
        Assertions.assertTrue(fields.get("z0").note().startsWith(
                "looks like timestamp with time zone (ISO 8601) yyyy-MM-dd'T'HH:mm:ss: declare"),
                fields.get("z0").note());
    }
}
