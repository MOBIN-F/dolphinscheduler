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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SeatunnelTypesTest {

    private static void type(String expected, String column) {
        Assertions.assertEquals(expected, SeatunnelTypes.of(column), column);
    }

    @Test
    public void testMysql() {
        type("int", "INT");
        type("int", "int(11)");
        type("bigint", "INT UNSIGNED");
        type("bigint", "int(10) unsigned");
        type("bigint", "BIGINT");
        type("decimal(20, 0)", "BIGINT UNSIGNED");
        type("decimal(20, 0)", "bigint(20) unsigned");
        type("tinyint", "TINYINT");
        type("smallint", "tinyint unsigned");
        type("boolean", "TINYINT(1)");
        type("boolean", "BIT(1)");
        type("int", "MEDIUMINT");
        type("decimal(12, 2)", "DECIMAL(12,2)");
        type("decimal(10, 0)", "decimal(10)");
        type("float", "FLOAT");
        type("double", "DOUBLE");
        type("timestamp", "DATETIME");
        type("timestamp", "datetime(3)");
        type("timestamp", "TIMESTAMP");
        type("date", "DATE");
        type("time", "TIME");
        type("string", "VARCHAR(50)");
        type("string", "LONGTEXT");
        type("string", "JSON");
        type("string", "enum('a','b')");
        type("bytes", "BLOB");
        Assertions.assertNull(SeatunnelTypes.of("geometry"));
        Assertions.assertNull(SeatunnelTypes.of(null));
    }

    @Test
    public void testPostgresql() {
        type("int", "integer");
        type("int", "int4");
        type("bigint", "int8");
        type("smallint", "int2");
        type("bigint", "bigserial");
        type("int", "serial");
        type("decimal(38, 18)", "numeric");
        type("decimal(18, 4)", "numeric(18,4)");
        type("float", "real");
        type("double", "double precision");
        type("double", "float8");
        type("timestamp", "timestamp without time zone");
        type("timestamp", "timestamp with time zone");
        type("string", "character varying(255)");
        type("string", "uuid");
        type("string", "jsonb");
        type("boolean", "boolean");
        type("bytes", "bytea");
        type("decimal(19, 4)", "money");
    }

    @Test
    public void testClickhouse() {
        type("bigint", "Nullable(Int64)");
        type("tinyint", "Int8");
        type("smallint", "UInt8");
        type("bigint", "UInt32");
        type("decimal(20, 0)", "UInt64");
        type("float", "Float32");
        type("double", "Float64");
        type("decimal(18, 4)", "Decimal(18, 4)");
        type("decimal(18, 4)", "Decimal64(4)");
        type("timestamp", "DateTime64(3)");
        type("timestamp", "DateTime('Asia/Shanghai')");
        type("date", "Date32");
        type("string", "LowCardinality(String)");
        type("string", "FixedString(16)");
        type("boolean", "Bool");
        Assertions.assertNull(SeatunnelTypes.of("Array(String)"));
    }

    @Test
    public void testNormalize() {
        Assertions.assertEquals("decimal(10,2)", SeatunnelTypes.normalize("Decimal(10, 2)"));
        Assertions.assertEquals("int", SeatunnelTypes.normalize("INTEGER"));
    }
}
