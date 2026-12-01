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

import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The conversions of the Sql transform of SeaTunnel 2.3.13 (Zeta SQL): a CAST accepts only some types for each
 * target type ({@code CastFunction.getCastType}), the other ones fail the job when its DAG is built, e.g. a string
 * can not be CAST AS TIMESTAMP. The conversions which work are written by {@link #expression}.
 */
public final class SqlConversions {

    /** The type of a value in the Sql transform */
    enum Kind {
        TINYINT, SMALLINT, INT, BIGINT,
        /** An integer column of a source table: INT or BIGINT */
        INTEGER,
        FLOAT, DOUBLE, DECIMAL, STRING, BOOLEAN, TIMESTAMP, DATE, TIME, BYTES, COMPLEX
    }

    static final String DATETIME_FORMAT = "yyyy-MM-dd HH:mm:ss";
    static final String DATE_FORMAT = "yyyy-MM-dd";
    static final String TIME_ZONE = "UTC";

    private static final Set<Kind> INTEGERS = EnumSet.of(Kind.TINYINT, Kind.SMALLINT, Kind.INT, Kind.BIGINT);
    private static final Pattern DECIMAL = Pattern.compile("(?i)^decimal\\s*\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)$");
    /** The format of the sampled times with a time zone, e.g. yyyy-MM-dd'T'HH:mm:ss.SSSSSS */
    private static final Pattern ZONED_FORMAT =
            Pattern.compile("timestamp with time zone \\(ISO 8601\\) (yyyy-MM-dd'T'HH:mm(?::ss(?:\\.S{1,9})?)?)");
    private static final Pattern FORMAT = Pattern.compile("looks like (?:timestamp|date) ([yMdHhms'T:/ .S-]+)$");
    /** The words which are quoted with backticks as a field or alias name in the Sql transform */
    private static final Set<String> KEYWORDS = Set.of("time", "date", "timestamp", "datetime", "user", "year", "month",
            "day", "hour", "minute", "second", "value", "values", "order", "group", "key", "keys", "from", "to", "by",
            "select", "where", "table", "index", "interval", "position", "level", "type", "status", "zone", "end",
            "case", "when", "then", "else", "and", "or", "not", "null", "true", "false", "in", "is", "as", "on", "all",
            "limit", "offset", "comment", "desc", "asc", "default", "current", "row", "rows", "range", "character");

    private SqlConversions() {
    }

    /**
     * @param type a SeaTunnel type ({@code bigint}, {@code decimal(10, 2)}, {@code row}) or the family of a column of
     *             a source table ({@code integer}, {@code float})
     * @return null when it is not known
     */
    static Kind kind(String type) {
        if (type == null || type.isBlank()) {
            return null;
        }
        String lower = type.trim().toLowerCase(Locale.ROOT);
        if (lower.startsWith("decimal") || lower.startsWith("numeric")) {
            return Kind.DECIMAL;
        }
        if (lower.startsWith("varchar") || lower.startsWith("char")) {
            return Kind.STRING;
        }
        switch (lower) {
            case "tinyint":
            case "byte":
                return Kind.TINYINT;
            case "smallint":
                return Kind.SMALLINT;
            case "int":
                return Kind.INT;
            case "bigint":
            case "long":
                return Kind.BIGINT;
            case "integer":
                return Kind.INTEGER;
            case "float":
                return Kind.FLOAT;
            case "double":
                return Kind.DOUBLE;
            case "string":
            case "text":
                return Kind.STRING;
            case "boolean":
                return Kind.BOOLEAN;
            case "timestamp":
            case "datetime":
            case "timestamp_tz":
                return Kind.TIMESTAMP;
            case "date":
                return Kind.DATE;
            case "time":
                return Kind.TIME;
            case "bytes":
            case "binary":
                return Kind.BYTES;
            default:
                return lower.startsWith("row") || lower.startsWith("map") || lower.startsWith("array")
                        || lower.equals("complex") ? Kind.COMPLEX : null;
        }
    }

    /**
     * @param castType the type of {@code CAST(x AS <type>)}, e.g. {@code TIMESTAMP}, {@code DECIMAL(10, 2)}
     * @return why SeaTunnel can not run the CAST, null when it can or when the type of x is not known
     */
    static String unsupportedCast(String fromType, String castType) {
        String target = castType.trim().toUpperCase(Locale.ROOT);
        String name = target.replaceAll("\\s*\\(.*$", "");
        if (name.equals("DECIMAL")) {
            return DECIMAL.matcher(target).matches() ? null
                    : "DECIMAL needs a precision and a scale, e.g. DECIMAL(20, 0)";
        }
        Set<Kind> allowed = allowed(name);
        if (allowed == null) {
            return name + " is not a type of the CAST of the Sql transform (types: STRING, INT, BIGINT, DOUBLE, "
                    + "FLOAT, DECIMAL(p, s), BOOLEAN, TIMESTAMP, DATE, TIME, BYTES)";
        }
        Kind from = kind(fromType);
        if (from == null || allowed.isEmpty()) {
            return null;
        }
        boolean supported = from == Kind.INTEGER
                ? allowed.contains(Kind.INT) == allowed.contains(Kind.BIGINT) ? allowed.contains(Kind.INT) : true
                : allowed.contains(from);
        return supported ? null : "the Sql transform of SeaTunnel can not CAST " + from.name() + " AS " + name;
    }

    /**
     * @return the types a CAST to the type accepts, empty for any type, null for a type the CAST does not know
     */
    private static Set<Kind> allowed(String name) {
        switch (name) {
            case "STRING":
            case "VARCHAR":
            case "BYTES":
            case "BINARY":
                return EnumSet.noneOf(Kind.class);
            case "TINYINT":
            case "BYTE":
                return EnumSet.of(Kind.TINYINT, Kind.STRING);
            case "SMALLINT":
                return EnumSet.of(Kind.TINYINT, Kind.SMALLINT, Kind.STRING);
            case "INT":
            case "INTEGER":
            case "BIGINT":
            case "LONG":
                return EnumSet.of(Kind.TINYINT, Kind.SMALLINT, Kind.INT, Kind.BIGINT, Kind.STRING);
            case "FLOAT":
            case "DOUBLE":
                return EnumSet.of(Kind.TINYINT, Kind.SMALLINT, Kind.INT, Kind.BIGINT, Kind.FLOAT, Kind.DOUBLE,
                        Kind.STRING);
            case "TIMESTAMP":
            case "DATETIME":
                return EnumSet.of(Kind.TIMESTAMP, Kind.BIGINT);
            case "DATE":
                return EnumSet.of(Kind.TIMESTAMP, Kind.DATE, Kind.INT);
            case "TIME":
                return EnumSet.of(Kind.TIMESTAMP, Kind.TIME, Kind.INT);
            case "BOOLEAN":
                return EnumSet.of(Kind.BOOLEAN, Kind.STRING, Kind.TINYINT, Kind.SMALLINT, Kind.INT, Kind.BIGINT,
                        Kind.FLOAT, Kind.DOUBLE);
            default:
                return null;
        }
    }

    /**
     * @return the conversion to use instead of an unsupported CAST, null when there is none
     */
    static String castFix(String inner, String fromType, String castType, String note) {
        String lower = castType.trim().toLowerCase(Locale.ROOT);
        String name = lower.replaceAll("\\s*\\(.*$", "");
        Matcher digits = Pattern.compile("\\(\\s*(\\d+)\\s*(?:,\\s*(\\d+)\\s*)?\\)").matcher(lower);
        String target;
        switch (name) {
            case "datetime":
                target = "timestamp";
                break;
            case "integer":
                target = "int";
                break;
            case "long":
                target = "bigint";
                break;
            case "numeric":
            case "decimal":
                target = digits.find()
                        ? "decimal(" + digits.group(1) + ", " + (digits.group(2) == null ? "0" : digits.group(2)) + ")"
                        : "decimal(38, 18)";
                break;
            case "text":
            case "varchar":
            case "char":
                target = "string";
                break;
            case "real":
                target = "float";
                break;
            default:
                target = name;
        }
        return expression(inner, fromType, target, note);
    }

    /**
     * @param field  the field, or an expression, in the Sql transform
     * @param from   its SeaTunnel type
     * @param to     the schema type of the column, e.g. {@code timestamp}, {@code decimal(12, 2)}
     * @param note   the format of the sampled values, e.g. {@code looks like epoch seconds}
     * @return the Zeta SQL expression converting the field, the field when no conversion is needed, null when it
     *         can not be converted
     */
    public static String expression(String field, String from, String to, String note) {
        Kind source = kind(from);
        Kind target = kind(to);
        if (target == null) {
            return null;
        }
        if (source == target && target != Kind.DECIMAL) {
            return field;
        }
        String text = note == null ? "" : note;
        EpochUnit unit = EpochUnit.of(text, source == Kind.INT);
        switch (target) {
            case TIMESTAMP:
                if (source == Kind.STRING) {
                    // a date only is a DATE, written into the timestamp column by the sink
                    return parse(field, text, DATETIME_FORMAT);
                }
                if (source == Kind.BIGINT || source == Kind.INT || source == Kind.INTEGER) {
                    return epoch(field, unit, DATETIME_FORMAT);
                }
                // the sink writes a date into a timestamp column
                return source == Kind.DATE ? field : null;
            case DATE:
                if (source == Kind.STRING) {
                    String parsed = parse(field, text, DATE_FORMAT);
                    return parsed.contains("HH") ? "CAST(" + parsed + " AS DATE)" : parsed;
                }
                if (source == Kind.TIMESTAMP) {
                    return "CAST(" + field + " AS DATE)";
                }
                if (source == Kind.BIGINT || source == Kind.INT || source == Kind.INTEGER) {
                    return epoch(field, unit, DATE_FORMAT);
                }
                return null;
            case TIME:
                if (source == Kind.STRING) {
                    return "PARSEDATETIME(" + field + ", 'HH:mm:ss')";
                }
                return source == Kind.TIMESTAMP ? "CAST(" + field + " AS TIME)" : null;
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
                if (source == Kind.BOOLEAN) {
                    return "CASE WHEN " + field + " THEN 1 ELSE 0 END";
                }
                return source == Kind.STRING || INTEGERS.contains(source) || source == Kind.INTEGER
                        ? "CAST(" + field + " AS " + target.name() + ")"
                        : null;
            case DECIMAL:
                Matcher decimal = DECIMAL.matcher(to.trim());
                if (source == Kind.DECIMAL && to.trim().equalsIgnoreCase(from == null ? "" : from.trim())) {
                    return field;
                }
                return decimal.matches()
                        ? "CAST(" + field + " AS DECIMAL(" + decimal.group(1) + ", " + decimal.group(2) + "))"
                        : null;
            case FLOAT:
            case DOUBLE:
                if (source == Kind.DECIMAL) {
                    return "CAST(CAST(" + field + " AS STRING) AS " + target.name() + ")";
                }
                return source == null || source == Kind.COMPLEX || source == Kind.BOOLEAN
                        || source == Kind.TIMESTAMP || source == Kind.DATE || source == Kind.TIME
                        || source == Kind.BYTES ? null : "CAST(" + field + " AS " + target.name() + ")";
            case BOOLEAN:
                return source == Kind.STRING || INTEGERS.contains(source) || source == Kind.FLOAT
                        || source == Kind.DOUBLE ? "CAST(" + field + " AS BOOLEAN)" : null;
            case STRING:
                return "CAST(" + field + " AS STRING)";
            default:
                return null;
        }
    }

    /**
     * An epoch number to a timestamp or a date in UTC: CAST(x AS TIMESTAMP) depends on the time zone of the server
     */
    /**
     * The precision of an epoch number, from the format of the sampled values
     */
    enum EpochUnit {

        SECONDS(1L, 0), MILLISECONDS(1_000L, 3), MICROSECONDS(1_000_000L, 6), NANOSECONDS(1_000_000_000L, 9);

        /** The units in a second */
        final long perSecond;
        /** The digits of the fraction of a second */
        final int digits;

        EpochUnit(long perSecond, int digits) {
            this.perSecond = perSecond;
            this.digits = digits;
        }

        /**
         * @param integer an int: seconds, the epoch milliseconds do not fit an int
         * @return the unit of the note, milliseconds when it is not known
         */
        static EpochUnit of(String note, boolean integer) {
            String text = note == null ? "" : note;
            for (EpochUnit unit : values()) {
                if (text.contains("epoch " + unit.name().toLowerCase(Locale.ROOT))) {
                    return unit;
                }
            }
            return integer ? SECONDS : MILLISECONDS;
        }
    }

    /**
     * An epoch number to a timestamp or a date in UTC, in the precision of the number: FROM_UNIXTIME only gives
     * the seconds, the fraction is added as text and parsed with the timestamp, e.g. for milliseconds
     * {@code PARSEDATETIME(CONCAT(FROM_UNIXTIME(x / 1000, 'yyyy-MM-dd HH:mm:ss', 'UTC'), '.',
     * LPAD(CAST(MOD(x, 1000) AS STRING), 3, '0')), 'yyyy-MM-dd HH:mm:ss.SSS')}.
     * CAST(x AS TIMESTAMP) is not used, it depends on the time zone of the server.
     */
    private static String epoch(String field, EpochUnit unit, String format) {
        String seconds = unit == EpochUnit.SECONDS ? field : field + " / " + unit.perSecond;
        if (unit == EpochUnit.SECONDS || format.equals(DATE_FORMAT)) {
            return "PARSEDATETIME(FROM_UNIXTIME(" + seconds + ", '" + format + "', '" + TIME_ZONE + "'), '" + format
                    + "')";
        }
        return "PARSEDATETIME(CONCAT(FROM_UNIXTIME(" + seconds + ", '" + format + "', '" + TIME_ZONE + "'), '.', "
                + "LPAD(CAST(MOD(" + field + ", " + unit.perSecond + ") AS STRING), " + unit.digits + ", '0')), '"
                + format + "." + "S".repeat(unit.digits) + "')";
    }

    /**
     * @return the parsing of a string in the format of the sampled values, the default format when it is not known.
     *         The format is a SQL string: the 'T' of ISO 8601 is replaced by a space instead of being quoted.
     */
    private static String parse(String field, String note, String fallback) {
        if (note.contains("timestamp with time zone")) {
            // the local date and time as written with their fraction, the offset is dropped
            Matcher zoned = ZONED_FORMAT.matcher(note);
            String format = zoned.find() ? zoned.group(1).replace("'T'", " ") : DATETIME_FORMAT;
            return "PARSEDATETIME(LEFT(REPLACE(" + field + ", 'T', ' '), " + format.length() + "), '" + format
                    + "')";
        }
        Matcher matcher = FORMAT.matcher(note.trim());
        String format = matcher.find() ? matcher.group(1).trim() : fallback;
        if (format.contains("'T'")) {
            return "PARSEDATETIME(REPLACE(" + field + ", 'T', ' '), '" + format.replace("'T'", " ") + "')";
        }
        return "PARSEDATETIME(" + field + ", '" + format + "')";
    }

    /**
     * @return the path in the Sql transform, the keywords and the names which are not plain quoted with backticks,
     *         e.g. {@code Payload.`Time`}
     */
    public static String sqlPath(List<String> parts) {
        return parts.stream().map(SqlConversions::sqlName).collect(Collectors.joining("."));
    }

    /**
     * @return the name quoted with backticks when it is a keyword or not a plain name
     */
    public static String sqlName(String name) {
        boolean plain = name.matches("[A-Za-z_]\\w*");
        return plain && !KEYWORDS.contains(name.toLowerCase(Locale.ROOT)) ? name
                : "`" + name.replace("`", "") + "`";
    }
}
