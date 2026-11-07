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

import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SqlConversionsTest {

    private static void unsupported(String from, String to) {
        Assertions.assertNotNull(SqlConversions.unsupportedCast(from, to), from + " AS " + to);
    }

    private static void supported(String from, String to) {
        Assertions.assertNull(SqlConversions.unsupportedCast(from, to), from + " AS " + to);
    }

    @Test
    public void testCastRulesOfSeatunnel() {
        unsupported("string", "TIMESTAMP");
        unsupported("string", "DATE");
        unsupported("string", "TIME");
        unsupported("int", "TIMESTAMP");
        supported("bigint", "TIMESTAMP");
        supported("timestamp", "DATE");
        supported("int", "DATE");
        unsupported("double", "BIGINT");
        unsupported("decimal(10, 2)", "INT");
        unsupported("decimal(10, 2)", "DOUBLE");
        supported("string", "BIGINT");
        supported("string", "DOUBLE");
        supported("double", "DECIMAL(20, 4)");
        supported("anything", "STRING");
        supported("int", "BOOLEAN");
        unsupported("bigint", "TINYINT");
        // the types the CAST does not know
        unsupported("string", "DECIMAL(10)");
        unsupported("string", "DECIMAL");
        unsupported("string", "NUMERIC(10, 2)");
        unsupported("string", "TEXT");
        // the integer column of a source table: INT or BIGINT
        supported("integer", "TIMESTAMP");
        unsupported("integer", "TINYINT");
        supported("integer", "BIGINT");
        // the type of the expression is not known
        supported(null, "TIMESTAMP");
    }

    @Test
    public void testExpressions() {
        String datetime = "PARSEDATETIME(ts, 'yyyy-MM-dd HH:mm:ss')";
        Assertions.assertEquals(datetime, SqlConversions.expression("ts", "string", "timestamp", null));
        // no quotes in the format of the SQL string
        Assertions.assertEquals("PARSEDATETIME(REPLACE(ts, 'T', ' '), 'yyyy-MM-dd HH:mm:ss')",
                SqlConversions.expression("ts", "string", "timestamp", "looks like timestamp yyyy-MM-dd'T'HH:mm:ss"));
        Assertions.assertEquals("PARSEDATETIME(LEFT(REPLACE(ts, 'T', ' '), 19), 'yyyy-MM-dd HH:mm:ss')",
                SqlConversions.expression("ts", "string", "timestamp",
                        "looks like timestamp with time zone (ISO 8601)"));
        Assertions.assertEquals("PARSEDATETIME(ts, 'yyyy-MM-dd')",
                SqlConversions.expression("ts", "string", "timestamp", "looks like date yyyy-MM-dd"));
        Assertions.assertEquals("CAST(PARSEDATETIME(ts, 'yyyy-MM-dd HH:mm:ss') AS DATE)",
                SqlConversions.expression("ts", "string", "date", "looks like timestamp yyyy-MM-dd HH:mm:ss"));
        // epoch numbers in UTC
        Assertions.assertEquals("PARSEDATETIME(FROM_UNIXTIME(Payload.`Time` / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), "
                + "'yyyy-MM-dd HH:mm:ss')",
                SqlConversions.expression("Payload.`Time`", "bigint", "timestamp",
                        "looks like epoch milliseconds"));
        Assertions.assertEquals("PARSEDATETIME(FROM_UNIXTIME(t, 'yyyy-MM-dd HH:mm:ss', 'UTC'), 'yyyy-MM-dd HH:mm:ss')",
                SqlConversions.expression("t", "bigint", "timestamp", "looks like epoch seconds"));
        Assertions.assertEquals("PARSEDATETIME(FROM_UNIXTIME(t, 'yyyy-MM-dd', 'UTC'), 'yyyy-MM-dd')",
                SqlConversions.expression("t", "int", "date", null));
        Assertions.assertEquals("d", SqlConversions.expression("d", "date", "timestamp", null));
        Assertions.assertEquals("CAST(a AS DECIMAL(12, 2))", SqlConversions.expression("a", "double", "decimal(12, 2)",
                null));
        Assertions.assertEquals("CAST(CAST(a AS STRING) AS DOUBLE)",
                SqlConversions.expression("a", "decimal(12, 2)", "double", null));
        Assertions.assertNull(SqlConversions.expression("a", "double", "bigint", null));
        Assertions.assertEquals("CAST(a AS BIGINT)", SqlConversions.expression("a", "string", "bigint", null));
        Assertions.assertEquals("CASE WHEN f THEN 1 ELSE 0 END",
                SqlConversions.expression("f", "boolean", "int", null));
        Assertions.assertEquals("CAST(f AS BOOLEAN)", SqlConversions.expression("f", "int", "boolean", null));
        Assertions.assertEquals("PARSEDATETIME(ts, 'yyyy-MM-dd HH:mm:ss')",
                SqlConversions.castFix("ts", "string", "DATETIME", null));
        Assertions.assertEquals("CAST(a AS DECIMAL(10, 0))",
                SqlConversions.castFix("a", "double", "DECIMAL(10)", null));
    }

    @Test
    public void testNames() {
        Assertions.assertEquals("Payload.`Time`", SqlConversions.sqlPath(List.of("Payload", "Time")));
        Assertions.assertEquals("`time`", SqlConversions.sqlName("time"));
        Assertions.assertEquals("`user`", SqlConversions.sqlName("user"));
        Assertions.assertEquals("deal", SqlConversions.sqlName("deal"));
        Assertions.assertEquals("`commit-timestamp`", SqlConversions.sqlName("commit-timestamp"));
    }
}
