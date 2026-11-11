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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The {@code schema} of a Kafka / Http / WebSocket source writing an existing table, written from the columns of the
 * table: the types of the columns decide, the sampled messages only tell which fields exist and which values can
 * not be parsed with the type of the column.
 */
public final class SinkSchemaHint {

    private static final Set<ConnectionType> SCHEMA_SOURCES =
            Set.of(ConnectionType.KAFKA, ConnectionType.HTTP, ConnectionType.WEBSOCKET);
    private static final Set<String> NUMBERS = Set.of("int", "bigint", "decimal", "double");

    private SinkSchemaHint() {
    }

    /**
     * @return the section of the prompt, empty without a Kafka / Http / WebSocket source and an existing sink table
     */
    public static String render(List<ConnectionSelection> selections) {
        ObjectDescription messages = null;
        ObjectDescription table = null;
        for (ConnectionSelection selection : selections) {
            if (messages == null && selection.role() == Role.SOURCE
                    && SCHEMA_SOURCES.contains(selection.connection().type())) {
                messages = selection.descriptions().stream().filter(description -> !description.fields().isEmpty())
                        .findFirst().orElse(null);
            }
            if (table == null && selection.writesExistingTable()) {
                table = selection.descriptions().stream().filter(description -> !description.fields().isEmpty())
                        .findFirst().orElse(null);
            }
        }
        if (messages == null || table == null) {
            return "";
        }
        Map<String, DescribedField> exact = new LinkedHashMap<>();
        Map<String, DescribedField> lower = new LinkedHashMap<>();
        // the nested fields not in an array by the last part of their path, e.g. deal: Payload.Deal
        Map<String, List<DescribedField>> nested = new LinkedHashMap<>();
        for (DescribedField field : messages.fields()) {
            if (field.name().contains("[")) {
                continue;
            }
            if (field.name().contains(".")) {
                String leaf = field.name().substring(field.name().lastIndexOf('.') + 1);
                nested.computeIfAbsent(leaf.toLowerCase(Locale.ROOT), name -> new ArrayList<>()).add(field);
                continue;
            }
            exact.putIfAbsent(field.name(), field);
            lower.putIfAbsent(field.name().toLowerCase(Locale.ROOT), field);
        }
        // the schema: a name is a type, or the fields of a nested object
        Map<String, Object> schema = new LinkedHashMap<>();
        List<String> select = new ArrayList<>();
        boolean promoted = false;
        boolean converted = false;
        List<String> renamed = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        List<String> conflicts = new ArrayList<>();
        List<String> unknown = new ArrayList<>();
        Set<String> used = new HashSet<>();
        String ingestion = ConnectionSelection.ingestionColumn(List.of(table));
        for (DescribedField column : table.fields()) {
            if (column.name().equals(ingestion)) {
                // the time of the write, not a field of the messages
                continue;
            }
            DescribedField field = exact.get(column.name());
            if (field == null) {
                field = lower.get(column.name().toLowerCase(Locale.ROOT));
            }
            if (field == null) {
                List<DescribedField> candidates = nested.getOrDefault(column.name().toLowerCase(Locale.ROOT),
                        List.of());
                field = candidates.size() == 1 ? candidates.get(0) : null;
            }
            String type = SeatunnelTypes.of(column.type());
            List<String> path = field == null ? null : List.of(field.name().split("\\."));
            if (field == null || type != null && !fits(schema, path)) {
                missing.add(column.name() + " " + column.type() + typeHint(column));
                continue;
            }
            used.add(path.get(0));
            if (type == null) {
                unknown.add(column.name() + " " + column.type() + " (field " + field.name() + ")");
                continue;
            }
            if (path.size() > 1) {
                promoted = true;
            } else if (!field.name().equals(column.name())) {
                renamed.add(field.name() + " -> " + column.name());
            }
            String sqlPath = SqlConversions.sqlPath(path);
            String alias = " AS " + SqlConversions.sqlName(column.name());
            String conflict = conflict(field, column, type);
            if (conflict != null) {
                String kept = field.type().startsWith("mixed") ? "string" : field.type();
                put(schema, path, kept);
                // only the conversions which are sure: epoch numbers, 0 / 1 into a boolean column
                boolean sure = conflict.contains("epoch") || conflict.startsWith("a number, not true")
                        || conflict.equals("values with a time zone");
                String conversion = sure ? SqlConversions.expression(sqlPath, kept, type, field.note()) : null;
                if (conversion != null && !conversion.equals(sqlPath)) {
                    converted = true;
                    select.add(conversion + alias);
                    conflicts.add(field.name() + " (" + conflict + "): keep \"" + kept + "\" in the schema and convert "
                            + "it in a `Sql` transform: " + conversion + alias
                            + (conversion.contains("FROM_UNIXTIME") ? " (UTC; use the time zone of the table if it "
                                    + "stores another local time)" : ""));
                } else {
                    select.add(sqlPath + alias);
                    conflicts.add(field.name() + " (" + conflict + "): keep \"" + kept
                            + "\" in the schema; there is no "
                            + "conversion to " + column.type() + " in the Sql transform of SeaTunnel, tell the user");
                }
                continue;
            }
            select.add(sqlPath + alias);
            put(schema, path, type);
        }
        if (schema.isEmpty()) {
            return "";
        }
        if (ingestion != null) {
            select.add("NOW() AS " + SqlConversions.sqlName(ingestion));
            converted = true;
        }
        StringBuilder text = new StringBuilder("### Source schema from the target table `" + table.object() + "`\n\n");
        text.append("The types of the fields of `").append(messages.object()).append("` are the schema types of the "
                + "columns, not the types guessed from the messages. Write this schema as it is (only the fields "
                + "written to the table; with `columns = [...]` instead of `fields` when a string key needs "
                + "`columnLength`):\n```hocon\nschema {\n  fields {\n");
        render(schema, "    ", text);
        text.append("  }\n}\n```\n");
        if (promoted || converted) {
            text.append(promoted
                    ? "- The nested fields become the columns with a `Sql` transform after the source"
                    : "- The conversions go into a `Sql` transform after the source")
                    .append(" (the Sql transform of SeaTunnel can not CAST a string AS TIMESTAMP / DATE, nor a "
                            + "DOUBLE AS an integer; use these expressions):\n  `SELECT ")
                    .append(String.join(", ", select)).append(" FROM <plugin_output of the source>`\n");
        }
        if (!renamed.isEmpty()) {
            text.append("- Renamed to the column name with a `FieldMapper` or `Sql` transform: ")
                    .append(String.join(", ", renamed)).append("\n");
        }
        if (!missing.isEmpty()) {
            text.append("- Columns without a field of the same name: ").append(String.join(", ", missing))
                    .append(". If another field (e.g. a nested one) gives the value, add it to the schema with the "
                            + "schema type of the column and map it; otherwise list them in the explanation.\n");
        }
        if (!conflicts.isEmpty()) {
            text.append("- Values which can not be parsed with the type of the column: ")
                    .append(String.join("; ", conflicts)).append("\n");
        }
        if (!unknown.isEmpty()) {
            text.append("- Columns of a type without a schema type, choose a compatible one: ")
                    .append(String.join(", ", unknown)).append("\n");
        }
        List<String> unused = new ArrayList<>();
        exact.keySet().stream().filter(name -> !used.contains(name)).forEach(unused::add);
        if (!unused.isEmpty()) {
            text.append("- Fields of the messages without a column, not written: ").append(String.join(", ", unused))
                    .append("\n");
        }
        return text.toString();
    }

    /**
     * @return whether the path can be added: no part of it is already a field of a scalar type
     */
    @SuppressWarnings("unchecked")
    private static boolean fits(Map<String, Object> schema, List<String> path) {
        Map<String, Object> level = schema;
        for (int i = 0; i < path.size(); i++) {
            Object value = level.get(path.get(i));
            if (value == null) {
                return true;
            }
            if (!(value instanceof Map) || i == path.size() - 1) {
                return false;
            }
            level = (Map<String, Object>) value;
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private static void put(Map<String, Object> schema, List<String> path, String type) {
        Map<String, Object> level = schema;
        for (int i = 0; i < path.size() - 1; i++) {
            level = (Map<String, Object>) level.computeIfAbsent(path.get(i), name -> new LinkedHashMap<>());
        }
        level.put(path.get(path.size() - 1), type);
    }

    @SuppressWarnings("unchecked")
    private static void render(Map<String, Object> schema, String indent, StringBuilder text) {
        for (Map.Entry<String, Object> entry : schema.entrySet()) {
            if (entry.getValue() instanceof Map) {
                text.append(indent).append(key(entry.getKey())).append(" {\n");
                render((Map<String, Object>) entry.getValue(), indent + "  ", text);
                text.append(indent).append("}\n");
            } else {
                text.append(indent).append(key(entry.getKey())).append(" = \"").append(entry.getValue())
                        .append("\"\n");
            }
        }
    }

    private static String typeHint(DescribedField column) {
        String type = SeatunnelTypes.of(column.type());
        return type == null ? "" : " (schema type \"" + type + "\")";
    }

    /**
     * @return why the sampled values can not be parsed with the type of the column, null when they can
     */
    static String conflict(DescribedField field, DescribedField column, String schemaType) {
        String jsonType = field.type() == null ? "" : field.type();
        if (jsonType.startsWith("null")) {
            return null;
        }
        SinkTableChecker.Family to = SinkTableChecker.family(column.type(), true);
        if (jsonType.startsWith("mixed")) {
            return to == SinkTableChecker.Family.STRING ? null : "values of several types";
        }
        if (jsonType.equals("object") || jsonType.startsWith("array")) {
            return to == SinkTableChecker.Family.STRING || to == SinkTableChecker.Family.COMPLEX ? null
                    : "a JSON " + (jsonType.equals("object") ? "object" : "array");
        }
        if (to == null) {
            return null;
        }
        String note = field.note() == null ? "" : field.note();
        switch (to) {
            case TIMESTAMP:
            case DATE:
            case TIME:
                if (NUMBERS.contains(jsonType)) {
                    return note.contains("epoch") ? note.replace("looks like ", "") : "a number";
                }
                // SeaTunnel parses no time zone in a timestamp of the json format
                if (jsonType.equals("string") && note.contains("timestamp with time zone")) {
                    return "values with a time zone";
                }
                if (jsonType.equals("string") && note.contains("mixed formats")) {
                    return "values of several formats";
                }
                return null;
            case BOOLEAN:
                return jsonType.equals("boolean") || jsonType.equals("string") ? null : "a number, not true / false";
            case INTEGER:
            case FLOAT:
            case DECIMAL:
                if (jsonType.equals("boolean")) {
                    return "true / false";
                }
                if (jsonType.equals("string")) {
                    String sample = field.sample() == null ? "" : field.sample().replaceAll("^\"|\"$", "").trim();
                    return note.contains("numeric string") || sample.isEmpty()
                            || sample.matches("-?\\d+(\\.\\d+)?([eE][-+]?\\d+)?") ? null : "text values";
                }
                // a fraction into an integer column
                if (to == SinkTableChecker.Family.INTEGER && jsonType.equals("double")
                        && !schemaType.startsWith("decimal")) {
                    return "numbers with a fraction";
                }
                return null;
            default:
                return null;
        }
    }

    /**
     * @return the key of the schema, quoted when it is not a plain name
     */
    private static String key(String name) {
        return name.matches("[A-Za-z_][\\w]*") ? name : "\"" + name.replace("\"", "\\\"") + "\"";
    }
}
