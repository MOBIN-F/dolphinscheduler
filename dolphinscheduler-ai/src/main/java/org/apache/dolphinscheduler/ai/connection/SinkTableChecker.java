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
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator.PluginBlock;
import org.apache.dolphinscheduler.ai.seatunnel.validation.ValidationIssue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigObject;
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;

/**
 * Checks a generated config against the structure of the existing tables it writes: the existing table decides the
 * columns and their types. The fields reaching the sink are only checked when they can be known from the config
 * (the schema of the source, the selected source table, a Sql or FieldMapper transform), otherwise nothing is
 * reported. The issues are fixed by the LLM like the other validation errors.
 */
public final class SinkTableChecker {

    private static final Pattern PARAMETER = Pattern.compile("\\$\\{[^}]*}");
    private static final String TOKEN = "__ds_param__";
    private static final Pattern ALIAS = Pattern.compile("(?is)^(.+?)\\s+as\\s+([`\"]?[\\w$]+[`\"]?)$");
    private static final Pattern CAST = Pattern.compile(
            "(?is)^cast\\s*\\(.+\\s+as\\s+([a-z]+(?:\\s*\\(\\s*\\d+\\s*(?:,\\s*\\d+\\s*)?\\))?)\\s*\\)$");
    private static final Pattern IDENTIFIER = Pattern.compile("^(?:[`\"]?[\\w$]+[`\"]?\\.)*[`\"]?([\\w$]+)[`\"]?$");
    private static final Set<String> INPUT_KEYS = Set.of("plugin_input", "source_table_name");
    private static final Set<String> OUTPUT_KEYS = Set.of("plugin_output", "result_table_name");

    enum Family {
        STRING, BOOLEAN, INTEGER, FLOAT, DECIMAL, DATE, TIME, TIMESTAMP, BYTES, COMPLEX
    }

    /**
     * A field reaching the sink, the type is null when it is not known.
     */
    record Field(String name, String type) {
    }

    private record Plugin(String section, String name, Config config, String location, List<String> inputs,
                          List<String> outputs) {
    }

    private SinkTableChecker() {
    }

    public static List<ValidationIssue> check(String configText, List<ConnectionSelection> selections) {
        List<ValidationIssue> issues = new ArrayList<>();
        if (selections == null || selections.stream().noneMatch(SinkTableChecker::checked)) {
            return issues;
        }
        List<Plugin> plugins = new ArrayList<>();
        try {
            // The task parameters may be unquoted, they are not resolved
            String text = PARAMETER.matcher(configText).replaceAll(TOKEN);
            for (PluginBlock block : HoconValidator.extractBlocks(text)) {
                Config config = ConfigFactory.parseString(block.body());
                plugins.add(new Plugin(block.section(), block.name(), config, block.location(),
                        labels(config, INPUT_KEYS), labels(config, OUTPUT_KEYS)));
            }
        } catch (ConfigException e) {
            // The syntax errors are reported by the local validation
            return issues;
        }
        List<ObjectDescription> sourceTables = selections.stream()
                .filter(selection -> selection.role() == Role.SOURCE)
                .flatMap(selection -> selection.descriptions().stream()).collect(Collectors.toList());
        for (Plugin sink : plugins) {
            if (!sink.section().equals("sink")) {
                continue;
            }
            String table = string(sink.config(), "table");
            if (table == null || table.contains(TOKEN)) {
                continue;
            }
            ObjectDescription target = selections.stream().filter(SinkTableChecker::checked)
                    .flatMap(selection -> selection.descriptions().stream())
                    .filter(description -> lastPart(description.object()).equalsIgnoreCase(lastPart(table)))
                    .findFirst().orElse(null);
            if (target == null) {
                continue;
            }
            checkSaveModes(sink, target, issues);
            // The columns of an insert written by the LLM are not known
            if (string(sink.config(), "query") != null) {
                continue;
            }
            List<Field> fields = upstream(sink, plugins, sourceTables, 0);
            if (fields != null) {
                checkFields(sink, target, fields, issues);
            }
        }
        return issues;
    }

    private static boolean checked(ConnectionSelection selection) {
        return selection.writesExistingTable() && !selection.descriptions().isEmpty();
    }

    private static void checkSaveModes(Plugin sink, ObjectDescription target, List<ValidationIssue> issues) {
        String schemaMode = string(sink.config(), "schema_save_mode");
        if (schemaMode != null && schemaMode.equalsIgnoreCase("RECREATE_SCHEMA")) {
            issues.add(ValidationIssue.error(sink.location(), "the table " + target.object() + " exists: "
                    + "schema_save_mode = RECREATE_SCHEMA drops it, remove the option"));
        }
        String dataMode = string(sink.config(), "data_save_mode");
        if (dataMode != null && dataMode.equalsIgnoreCase("DROP_DATA")) {
            issues.add(ValidationIssue.error(sink.location(), "the table " + target.object() + " exists: "
                    + "data_save_mode = DROP_DATA deletes its rows, use APPEND_DATA or remove the option"));
        }
    }

    private static void checkFields(Plugin sink, ObjectDescription target, List<Field> fields,
                                    List<ValidationIssue> issues) {
        Map<String, DescribedField> columns = new LinkedHashMap<>();
        Map<String, DescribedField> byLowerCase = new LinkedHashMap<>();
        for (DescribedField column : target.fields()) {
            columns.put(column.name(), column);
            byLowerCase.put(column.name().toLowerCase(Locale.ROOT), column);
        }
        String names = target.fields().stream().map(DescribedField::name).collect(Collectors.joining(", "));
        Set<String> written = fields.stream().map(field -> field.name().toLowerCase(Locale.ROOT))
                .collect(Collectors.toSet());
        for (Field field : fields) {
            DescribedField column = columns.get(field.name());
            if (column == null) {
                DescribedField other = byLowerCase.get(field.name().toLowerCase(Locale.ROOT));
                issues.add(ValidationIssue.error(sink.location(), other != null
                        ? "the field '" + field.name() + "' must have the exact name of the column '" + other.name()
                                + "' of " + target.object()
                        : "the field '" + field.name() + "' is not a column of " + target.object()
                                + ": rename it to a column or do not write it (columns: " + names + ")"));
                continue;
            }
            Family from = family(field.type(), false);
            Family to = family(column.type(), true);
            if (from != null && to != null && !compatible(from, to)) {
                issues.add(ValidationIssue.error(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + ": write the type of the column in the source schema, or CAST it in a Sql transform"));
            }
        }
        for (DescribedField column : target.fields()) {
            if (column.required() && !written.contains(column.name().toLowerCase(Locale.ROOT))) {
                issues.add(ValidationIssue.error(sink.location(), "the column '" + column.name() + "' of "
                        + target.object() + " is not null and has no default, no field writes it: write it, or "
                        + "tell the user which source field is missing"));
            }
        }
    }

    /**
     * @return the fields reaching a plugin, null when they can not be known
     */
    private static List<Field> upstream(Plugin plugin, List<Plugin> plugins, List<ObjectDescription> sourceTables,
                                        int depth) {
        if (depth > 10) {
            return null;
        }
        Plugin producer = null;
        if (plugin.inputs().isEmpty()) {
            List<Plugin> sources = plugins.stream().filter(item -> item.section().equals("source"))
                    .collect(Collectors.toList());
            boolean transforms = plugins.stream().anyMatch(item -> item.section().equals("transform"));
            if (sources.size() == 1 && !transforms) {
                producer = sources.get(0);
            }
        } else if (plugin.inputs().size() == 1) {
            String input = plugin.inputs().get(0);
            producer = plugins.stream().filter(item -> item != plugin && item.outputs().contains(input))
                    .findFirst().orElse(null);
        }
        if (producer == null) {
            return null;
        }
        if (producer.section().equals("source")) {
            return sourceFields(producer, sourceTables);
        }
        List<Field> input = upstream(producer, plugins, sourceTables, depth + 1);
        if (input == null) {
            return null;
        }
        String name = producer.name().toLowerCase(Locale.ROOT);
        if (name.equals("sql")) {
            String query = string(producer.config(), "query");
            return query == null ? null : selectList(query, input);
        }
        if (name.equals("fieldmapper")) {
            return fieldMapper(producer.config(), input);
        }
        return null;
    }

    private static List<Field> sourceFields(Plugin source, List<ObjectDescription> sourceTables) {
        Config config = source.config();
        if (config.hasPath("schema.columns")) {
            try {
                List<Field> fields = new ArrayList<>();
                for (Config column : config.getConfigList("schema.columns")) {
                    fields.add(new Field(string(column, "name"), string(column, "type")));
                }
                return fields.stream().anyMatch(field -> field.name() == null) ? null : fields;
            } catch (ConfigException e) {
                return null;
            }
        }
        if (config.hasPath("schema.fields")) {
            try {
                ConfigObject object = config.getObject("schema.fields");
                List<Field> fields = new ArrayList<>();
                for (Map.Entry<String, ConfigValue> entry : object.entrySet()) {
                    ConfigValue value = entry.getValue();
                    fields.add(new Field(entry.getKey(),
                            value.valueType() == ConfigValueType.STRING ? (String) value.unwrapped() : "row"));
                }
                return fields;
            } catch (ConfigException e) {
                return null;
            }
        }
        if (!source.name().equalsIgnoreCase("Jdbc")) {
            return null;
        }
        String tablePath = string(config, "table_path");
        if (tablePath != null) {
            ObjectDescription table = table(sourceTables, tablePath);
            return table == null ? null : columns(table);
        }
        String query = string(config, "query");
        if (query == null) {
            return null;
        }
        Matcher from = Pattern.compile("(?is)\\bfrom\\s+([`\"\\w$.]+)").matcher(query);
        ObjectDescription table = from.find() ? table(sourceTables, from.group(1).replaceAll("[`\"]", "")) : null;
        return table == null ? null : selectList(query, columns(table));
    }

    private static ObjectDescription table(List<ObjectDescription> tables, String path) {
        return tables.stream().filter(table -> lastPart(table.object()).equalsIgnoreCase(lastPart(path)))
                .findFirst().orElse(null);
    }

    /**
     * The database types of a source table, mapped to the SeaTunnel types for the comparison.
     */
    private static List<Field> columns(ObjectDescription table) {
        return table.fields().stream().map(field -> new Field(field.name(), databaseType(field.type())))
                .collect(Collectors.toList());
    }

    private static String databaseType(String type) {
        Family family = family(type, true);
        return family == null ? null : family.name().toLowerCase(Locale.ROOT);
    }

    /**
     * The fields of {@code select a, b as c, cast(d as int) as e from t}, null when an item can not be known.
     */
    static List<Field> selectList(String query, List<Field> input) {
        String text = query.trim();
        if (!text.toLowerCase(Locale.ROOT).startsWith("select")) {
            return null;
        }
        text = text.substring("select".length());
        int end = topLevelFrom(text);
        if (end < 0) {
            return null;
        }
        String list = text.substring(0, end).trim().replaceFirst("(?i)^distinct\\s+", "");
        Map<String, Field> byName = new LinkedHashMap<>();
        input.forEach(field -> byName.put(field.name().toLowerCase(Locale.ROOT), field));
        List<Field> fields = new ArrayList<>();
        for (String item : splitTopLevel(list)) {
            String expression = item.trim();
            if (expression.equals("*")) {
                fields.addAll(input);
                continue;
            }
            Matcher alias = ALIAS.matcher(expression);
            if (alias.matches()) {
                String name = alias.group(2).replaceAll("[`\"]", "");
                String source = alias.group(1).trim();
                Matcher cast = CAST.matcher(source);
                Matcher identifier = IDENTIFIER.matcher(source);
                String type = cast.matches() ? cast.group(1)
                        : identifier.matches() && byName.containsKey(identifier.group(1).toLowerCase(Locale.ROOT))
                                ? byName.get(identifier.group(1).toLowerCase(Locale.ROOT)).type()
                                : null;
                fields.add(new Field(name, type));
                continue;
            }
            Matcher identifier = IDENTIFIER.matcher(expression);
            if (!identifier.matches()) {
                return null;
            }
            String name = identifier.group(1);
            Field field = byName.get(name.toLowerCase(Locale.ROOT));
            fields.add(new Field(name, field == null ? null : field.type()));
        }
        return fields;
    }

    private static List<Field> fieldMapper(Config config, List<Field> input) {
        if (!config.hasPath("field_mapper")) {
            return null;
        }
        try {
            ConfigObject mapper = config.getObject("field_mapper");
            List<Field> fields = new ArrayList<>();
            for (Field field : input) {
                ConfigValue target = mapper.get(field.name());
                if (target != null && target.valueType() == ConfigValueType.STRING) {
                    fields.add(new Field((String) target.unwrapped(), field.type()));
                }
            }
            return fields;
        } catch (ConfigException e) {
            return null;
        }
    }

    private static int topLevelFrom(String text) {
        int depth = 0;
        char quote = 0;
        String lower = text.toLowerCase(Locale.ROOT);
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && lower.startsWith("from", i) && i > 0
                    && Character.isWhitespace(text.charAt(i - 1))
                    && (i + 4 == text.length() || Character.isWhitespace(text.charAt(i + 4)))) {
                return i;
            }
        }
        return -1;
    }

    private static List<String> splitTopLevel(String list) {
        List<String> items = new ArrayList<>();
        int depth = 0;
        char quote = 0;
        int start = 0;
        for (int i = 0; i < list.length(); i++) {
            char c = list.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                items.add(list.substring(start, i));
                start = i + 1;
            }
        }
        items.add(list.substring(start));
        return items;
    }

    /**
     * @param database a type of a database column, otherwise a SeaTunnel type
     * @return null when the type is not known
     */
    static Family family(String type, boolean database) {
        if (type == null || type.isBlank()) {
            return null;
        }
        String lower = type.trim().toLowerCase(Locale.ROOT);
        // ClickHouse wrappers
        while (lower.matches("(nullable|lowcardinality)\\(.*\\)")) {
            lower = lower.substring(lower.indexOf('(') + 1, lower.length() - 1);
        }
        if (!database) {
            if (lower.equals("string")) {
                return Family.STRING;
            }
            if (lower.equals("boolean")) {
                return Family.BOOLEAN;
            }
            if (lower.matches("tinyint|smallint|int|bigint|integer")) {
                return Family.INTEGER;
            }
            if (lower.matches("float|double")) {
                return Family.FLOAT;
            }
        }
        if (lower.startsWith("interval") || lower.contains("geometry") || lower.equals("null")) {
            return null;
        }
        if (lower.startsWith("array") || lower.startsWith("map") || lower.startsWith("row")
                || lower.startsWith("tuple") || lower.startsWith("struct")) {
            return Family.COMPLEX;
        }
        if (lower.contains("timestamp") || lower.startsWith("datetime")) {
            return Family.TIMESTAMP;
        }
        if (lower.startsWith("date")) {
            return Family.DATE;
        }
        if (lower.startsWith("time")) {
            return Family.TIME;
        }
        if (lower.startsWith("decimal") || lower.startsWith("numeric") || lower.startsWith("number")
                || lower.equals("money")) {
            return Family.DECIMAL;
        }
        if (lower.startsWith("float") || lower.startsWith("double") || lower.equals("real")) {
            return Family.FLOAT;
        }
        if (lower.startsWith("bool") || lower.equals("bit") || lower.equals("bit(1)") || lower.equals("tinyint(1)")) {
            return Family.BOOLEAN;
        }
        if (lower.contains("int") || lower.contains("serial")) {
            return Family.INTEGER;
        }
        if (lower.contains("char") || lower.contains("text") || lower.contains("string") || lower.startsWith("json")
                || lower.startsWith("enum") || lower.equals("uuid") || lower.contains("clob")) {
            return Family.STRING;
        }
        if (lower.contains("blob") || lower.contains("binary") || lower.equals("bytea") || lower.equals("bytes")) {
            return Family.BYTES;
        }
        return null;
    }

    static boolean compatible(Family from, Family to) {
        if (from == to) {
            return true;
        }
        switch (from) {
            case INTEGER:
                return to == Family.FLOAT || to == Family.DECIMAL;
            case FLOAT:
                return to == Family.DECIMAL;
            case DECIMAL:
                return to == Family.FLOAT;
            case DATE:
                return to == Family.TIMESTAMP;
            case BOOLEAN:
                // TINYINT columns of MySQL
                return to == Family.INTEGER;
            default:
                return false;
        }
    }

    private static List<String> labels(Config config, Set<String> keys) {
        List<String> labels = new ArrayList<>();
        for (String key : keys) {
            if (!config.hasPath(key)) {
                continue;
            }
            ConfigValue value = config.getValue(key);
            if (value.valueType() == ConfigValueType.LIST) {
                config.getList(key).unwrapped().forEach(item -> labels.add(String.valueOf(item)));
            } else {
                for (String label : String.valueOf(value.unwrapped()).split(",")) {
                    if (!label.isBlank()) {
                        labels.add(label.trim());
                    }
                }
            }
        }
        return labels;
    }

    private static String string(Config config, String path) {
        try {
            return config.hasPath(path) ? config.getString(path) : null;
        } catch (ConfigException e) {
            return null;
        }
    }

    private static String lastPart(String path) {
        String value = path.replaceAll("[`\"]", "");
        int dot = value.lastIndexOf('.');
        return dot >= 0 ? value.substring(dot + 1) : value;
    }
}
