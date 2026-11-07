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

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The SeaTunnel type of a database column, written in the {@code schema} of a Kafka / Http / WebSocket source which
 * writes an existing table: the type of the column decides, not the type guessed from the sampled messages.
 */
public final class SeatunnelTypes {

    private static final Pattern DECIMAL =
            Pattern.compile("^(?:decimal|numeric|number|dec)\\s*(?:\\(\\s*(\\d+)\\s*(?:,\\s*(-?\\d+)\\s*)?\\))?.*$");
    /** ClickHouse Decimal32(s), Decimal64(s), Decimal128(s), Decimal256(s) */
    private static final Pattern CLICKHOUSE_DECIMAL =
            Pattern.compile("^decimal(32|64|128|256)\\s*\\(\\s*(\\d+)\\s*\\)$");
    /** The display width of MySQL: int(11), bigint(20) */
    private static final Pattern WIDTH = Pattern.compile("^([a-z]+)\\s*\\(\\s*\\d+\\s*\\)(.*)$");
    private static final String MAX_DECIMAL = "decimal(38, 18)";

    private SeatunnelTypes() {
    }

    /**
     * @param columnType the type of a column, e.g. {@code BIGINT UNSIGNED}, {@code Nullable(Decimal(18,4))}
     * @return the SeaTunnel type, e.g. {@code decimal(20, 0)}; null when it is not known or not a scalar type
     */
    public static String of(String columnType) {
        if (columnType == null || columnType.isBlank()) {
            return null;
        }
        String type = columnType.trim().replaceAll("\\s+", " ");
        // ClickHouse wrappers
        while (type.matches("(?i)(nullable|lowcardinality)\\(.*\\)")) {
            type = type.substring(type.indexOf('(') + 1, type.length() - 1).trim();
        }
        // ClickHouse writes Int8, PostgreSQL int8 (a bigint)
        boolean clickhouse = type.matches("U?Int\\d+");
        String lower = type.toLowerCase(Locale.ROOT);
        if (lower.equals("tinyint(1)") || lower.equals("bit") || lower.equals("bit(1)") || lower.startsWith("bool")) {
            return "boolean";
        }
        String integer = integer(lower, clickhouse);
        if (integer != null) {
            return integer;
        }
        Matcher clickhouseDecimal = CLICKHOUSE_DECIMAL.matcher(lower);
        if (clickhouseDecimal.matches()) {
            int precision = clickhouseDecimal.group(1).equals("32") ? 9
                    : clickhouseDecimal.group(1).equals("64") ? 18 : 38;
            return decimal(precision, Integer.parseInt(clickhouseDecimal.group(2)));
        }
        Matcher decimal = DECIMAL.matcher(lower);
        if (decimal.matches()) {
            if (decimal.group(1) == null) {
                return MAX_DECIMAL;
            }
            int scale = decimal.group(2) == null ? 0 : Integer.parseInt(decimal.group(2));
            return decimal(Integer.parseInt(decimal.group(1)), scale);
        }
        if (lower.equals("money")) {
            return "decimal(19, 4)";
        }
        if (lower.matches("float4|float32|real|float(\\s*\\(\\s*([1-9]|1\\d|2[0-4])\\s*\\))?( unsigned)?")) {
            return "float";
        }
        if (lower.startsWith("double") || lower.startsWith("float")) {
            return "double";
        }
        SinkTableChecker.Family family = SinkTableChecker.family(lower, true);
        if (family == null) {
            return lower.contains("datetime") ? "timestamp" : null;
        }
        switch (family) {
            case STRING:
                return "string";
            case BOOLEAN:
                return "boolean";
            case DATE:
                return "date";
            case TIME:
                return "time";
            case TIMESTAMP:
                return "timestamp";
            case BYTES:
                return "bytes";
            case INTEGER:
                return "bigint";
            default:
                return null;
        }
    }

    /**
     * @return the type of an integer column, null for the other types
     */
    private static String integer(String type, boolean clickhouse) {
        String lower = type;
        Matcher width = WIDTH.matcher(lower);
        if (width.matches()) {
            lower = width.group(1) + width.group(2);
        }
        boolean unsigned = lower.endsWith(" unsigned") || lower.endsWith(" zerofill")
                || lower.contains(" unsigned ");
        String base = lower.replaceAll(" (unsigned|signed|zerofill)", "").trim();
        switch (base) {
            case "int8":
                return clickhouse ? "tinyint" : "bigint";
            case "tinyint":
                return unsigned ? "smallint" : "tinyint";
            case "smallint":
            case "int2":
            case "int16":
            case "smallserial":
            case "serial2":
                return unsigned ? "int" : "smallint";
            case "mediumint":
            case "int":
            case "integer":
            case "int4":
            case "int32":
            case "serial":
            case "serial4":
                return unsigned ? "bigint" : "int";
            case "bigint":
            case "int64":
            case "bigserial":
            case "serial8":
                return unsigned ? "decimal(20, 0)" : "bigint";
            case "uint8":
                return "smallint";
            case "uint16":
                return "int";
            case "uint32":
                return "bigint";
            case "uint64":
                return "decimal(20, 0)";
            case "int128":
            case "uint128":
                return "decimal(39, 0)";
            default:
                return null;
        }
    }

    private static String decimal(int precision, int scale) {
        if (precision > 38) {
            return MAX_DECIMAL;
        }
        return "decimal(" + precision + ", " + Math.max(0, Math.min(scale, precision)) + ")";
    }

    /**
     * @return the type to compare: lower case without spaces, {@code integer} is {@code int}
     */
    static String normalize(String type) {
        if (type == null) {
            return null;
        }
        String value = type.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+", "");
        return value.equals("integer") ? "int" : value;
    }
}
