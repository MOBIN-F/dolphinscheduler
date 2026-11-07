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
import java.util.HashMap;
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
 * (the schema of the source, also nested and of each table of a multi-table source, the selected source table, the
 * Sql, FieldMapper, Filter, Copy and Metadata transforms and the transforms keeping the fields), otherwise nothing is
 * reported. The issues are fixed by the LLM like the other validation errors.
 */
public final class SinkTableChecker {

    private static final Pattern PARAMETER = Pattern.compile("\\$\\{[^}]*}");
    private static final String TOKEN = "__ds_param__";
    private static final Pattern ALIAS = Pattern.compile("(?is)^(.+?)\\s+as\\s+([`\"]?[\\w$]+[`\"]?)$");
    private static final Pattern CAST = Pattern.compile(
            "(?is)^cast\\s*\\((.+)\\s+as\\s+([a-z_]+(?:\\s*\\(\\s*\\d+\\s*(?:,\\s*\\d+\\s*)?\\))?)\\s*\\)$");
    private static final Pattern NUMBER = Pattern.compile("^-?\\d+(\\.\\d+)?$");
    private static final Pattern PARSE_FUNCTION =
            Pattern.compile("(?is)^(?:parsedatetime|to_date)\\s*\\(.*,\\s*'([^']*)'\\s*\\)$");
    /** A part of a field path: a name, or a quoted name such as `commit-timestamp` */
    private static final String PART = "(?:`[^`]+`|\"[^\"]+\"|[\\w$]+)";
    private static final Pattern PATH = Pattern.compile("^" + PART + "(?:\\s*\\.\\s*" + PART + ")*$");
    private static final Pattern PATH_PART = Pattern.compile(PART);
    private static final Pattern DECIMAL_TYPE =
            Pattern.compile("(?i)^(?:decimal|numeric)\\s*\\(\\s*(\\d+)\\s*(?:,\\s*(\\d+)\\s*)?\\)");
    /** The transforms which keep the fields of their input */
    private static final Set<String> KEEPING_FIELDS =
            Set.of("tablemerge", "tablerename", "tablefilter", "filterrowkind", "replace");
    /** The metadata of the Metadata transform with a known type, the others depend on the source */
    private static final Set<String> STRING_METADATA = Set.of("database", "table", "rowkind");
    private static final Set<String> INPUT_KEYS = Set.of("plugin_input", "source_table_name");
    private static final Set<String> OUTPUT_KEYS = Set.of("plugin_output", "result_table_name");

    enum Family {
        STRING, BOOLEAN, INTEGER, FLOAT, DECIMAL, DATE, TIME, TIMESTAMP, BYTES, COMPLEX
    }

    /**
     * A field reaching the sink, the type is null when it is not known.
     *
     * @param declared the type is written in the config: the schema of the source or a CAST
     */
    record Field(String name, String type, List<Field> children, boolean declared) {

        Field(String name, String type) {
            this(name, type, null, false);
        }

        Field(String name, String type, List<Field> children) {
            this(name, type, children, false);
        }

        static Field declared(String name, String type, List<Field> children) {
            return new Field(name, type, children, true);
        }

        /**
         * @return the same field with another name, e.g. after a rename
         */
        Field withName(String other) {
            return new Field(other, type, children, declared);
        }
    }

    private record Plugin(String section, String name, Config config, String location, List<String> inputs,
                          List<String> outputs) {
    }

    private SinkTableChecker() {
    }

    public static List<ValidationIssue> check(String configText, List<ConnectionSelection> selections) {
        List<ValidationIssue> issues = new ArrayList<>();
        if (selections == null) {
            selections = List.of();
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
        // The CASTs of the Sql transforms, also without an existing target table
        Map<String, String> notes = notes(sourceTables);
        for (Plugin plugin : plugins) {
            if (plugin.section().equals("transform") && plugin.name().equalsIgnoreCase("sql")) {
                String query = string(plugin.config(), "query");
                if (query != null) {
                    checkCasts(plugin, query, upstream(plugin, plugins, sourceTables, 0), notes, issues);
                }
            }
        }
        if (selections.stream().noneMatch(SinkTableChecker::checked)) {
            return issues;
        }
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
            checkPrimaryKeys(sink, target, issues);
            // The columns of an insert written by the LLM are not known
            if (string(sink.config(), "query") != null) {
                continue;
            }
            List<Field> fields = upstream(sink, plugins, sourceTables, 0);
            if (fields != null) {
                checkFields(sink, target, fields, notes, issues);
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

    private static void checkPrimaryKeys(Plugin sink, ObjectDescription target, List<ValidationIssue> issues) {
        List<String> keys = target.fields().stream().filter(DescribedField::primaryKey).map(DescribedField::name)
                .collect(Collectors.toList());
        if (keys.isEmpty() || !sink.config().hasPath("primary_keys")) {
            return;
        }
        List<String> written;
        try {
            written = sink.config().getStringList("primary_keys");
        } catch (ConfigException e) {
            return;
        }
        Set<String> expected = keys.stream().map(key -> key.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        Set<String> actual = written.stream().map(key -> key.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        if (!expected.equals(actual)) {
            issues.add(ValidationIssue.error(sink.location(), "primary_keys must be the primary key of the table "
                    + target.object() + ": " + keys + ", not " + written));
        }
    }

    private static void checkFields(Plugin sink, ObjectDescription target, List<Field> fields,
                                    Map<String, String> notes, List<ValidationIssue> issues) {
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
            String schemaType = SeatunnelTypes.of(column.type());
            String type = schemaType == null ? "the type of the column" : "\"" + schemaType + "\"";
            if (from != null && to != null && !compatible(from, to)) {
                String conversion = schemaType == null ? null
                        : SqlConversions.expression(SqlConversions.sqlName(field.name()), field.type(), schemaType,
                                notes.get(field.name().toLowerCase(Locale.ROOT)));
                issues.add(ValidationIssue.error(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + ": write " + type + " in the source schema if the values can be parsed so, or convert "
                        + "it in a Sql transform" + (conversion == null ? ""
                                : ": " + conversion + " AS "
                                        + SqlConversions.sqlName(column.name()))));
            } else if (from != null && to != null && field.declared()
                    && !exact(field.type(), column.type(), from, to)) {
                // the type of the column, not the type guessed from the messages
                boolean narrower =
                        from == Family.DECIMAL && to == Family.DECIMAL && narrower(column.type(), field.type());
                issues.add(ValidationIssue.error(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + (narrower ? " (larger values overflow or the decimals are cut)" : "") + ": write " + type
                        + " (the schema type of the column) in the source schema, or in the CAST of the Sql "
                        + "transform"));
            } else if (from == Family.DECIMAL && to == Family.DECIMAL && narrower(column.type(), field.type())) {
                issues.add(ValidationIssue.warning(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + ": larger values overflow or the decimals are cut, CAST(" + field.name() + " AS "
                        + column.type() + ") in a Sql transform if the values fit"));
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
     * @return the format of the sampled values of the source fields (e.g. epoch seconds), by the lower case path and
     *         the lower case last part of the path when it is unique
     */
    private static Map<String, String> notes(List<ObjectDescription> sources) {
        Map<String, String> notes = new HashMap<>();
        Map<String, Integer> leaves = new HashMap<>();
        Map<String, String> leafNotes = new HashMap<>();
        for (ObjectDescription description : sources) {
            for (DescribedField field : description.fields()) {
                if (field.note() == null || field.note().isEmpty()) {
                    continue;
                }
                String name = field.name().toLowerCase(Locale.ROOT);
                notes.putIfAbsent(name, field.note());
                String leaf = name.substring(name.lastIndexOf('.') + 1);
                leaves.merge(leaf, 1, Integer::sum);
                leafNotes.put(leaf, field.note());
            }
        }
        leafNotes.forEach((leaf, note) -> {
            if (leaves.get(leaf) == 1) {
                notes.putIfAbsent(leaf, note);
            }
        });
        return notes;
    }

    /**
     * The CASTs SeaTunnel can not run, e.g. CAST(a string AS TIMESTAMP), and the CASTs of an epoch number AS
     * TIMESTAMP, which depend on the time zone of the server.
     *
     * @param input the fields reaching the transform, null when they are not known
     */
    private static void checkCasts(Plugin sql, String query, List<Field> input, Map<String, String> notes,
                                   List<ValidationIssue> issues) {
        Map<String, Field> byName = input == null ? Map.of() : byName(input);
        for (String[] cast : casts(query)) {
            String inner = cast[0].trim();
            String castType = cast[1].trim();
            String fromType = expressionType(inner, byName);
            String note = PATH.matcher(inner).matches()
                    ? notes.get(String.join(".", parts(inner)).toLowerCase(Locale.ROOT))
                    : null;
            if (note == null && PATH.matcher(inner).matches()) {
                List<String> parts = parts(inner);
                note = notes.get(parts.get(parts.size() - 1).toLowerCase(Locale.ROOT));
            }
            String text = "CAST(" + inner + " AS " + castType + ")";
            String reason = SqlConversions.unsupportedCast(fromType, castType);
            if (reason != null) {
                String fix = fromType == null ? null : SqlConversions.castFix(inner, fromType, castType, note);
                issues.add(ValidationIssue.error(sql.location(), text + ": " + reason
                        + (fix == null ? fromType == null ? "" : ", convert it another way or keep the type"
                                : fix.equals(inner) ? ", write " + inner + " without the CAST, the sink converts it"
                                        : ", use " + fix)));
                continue;
            }
            String target = castType.toUpperCase(Locale.ROOT).replaceAll("\\s*\\(.*$", "");
            SqlConversions.Kind from = SqlConversions.kind(fromType);
            if ((target.equals("TIMESTAMP") || target.equals("DATETIME")) && from == SqlConversions.Kind.BIGINT) {
                boolean seconds = note != null && note.contains("epoch seconds");
                issues.add(ValidationIssue.warning(sql.location(), text + " reads epoch milliseconds in the time "
                        + "zone of the SeaTunnel server" + (seconds ? ", but the values are epoch seconds (the "
                                + "result is in 1970)" : "")
                        + ": use " + SqlConversions.expression(inner, fromType, "timestamp", note)
                        + " (the time zone of the table, UTC by default)"));
            }
        }
    }

    /**
     * @return the expression and the type of every {@code CAST(expression AS type)} of the query, the nested ones too
     */
    static List<String[]> casts(String query) {
        List<String[]> casts = new ArrayList<>();
        String lower = query.toLowerCase(Locale.ROOT);
        Matcher start = Pattern.compile("(?i)\\bcast\\s*\\(").matcher(query);
        while (start.find()) {
            if (inQuote(query, start.start())) {
                continue;
            }
            int open = start.end() - 1;
            int depth = 0;
            char quote = 0;
            int close = -1;
            int as = -1;
            for (int i = open; i < query.length(); i++) {
                char c = query.charAt(i);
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
                    if (depth == 0) {
                        close = i;
                        break;
                    }
                } else if (depth == 1 && Character.isWhitespace(c) && lower.startsWith("as", i + 1)
                        && i + 3 < query.length() && Character.isWhitespace(query.charAt(i + 3))) {
                    as = i;
                }
            }
            if (close > 0 && as > open) {
                casts.add(new String[]{query.substring(open + 1, as), query.substring(as + 4, close)});
            }
        }
        return casts;
    }

    private static boolean inQuote(String text, int index) {
        char quote = 0;
        for (int i = 0; i < index; i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            }
        }
        return quote != 0;
    }

    /**
     * @return the SeaTunnel type of an expression of the Sql transform, null when it is not known
     */
    private static String expressionType(String expression, Map<String, Field> byName) {
        String text = expression.trim();
        Matcher cast = CAST.matcher(text);
        if (cast.matches()) {
            return cast.group(2);
        }
        if (text.startsWith("'") && text.endsWith("'")) {
            return "string";
        }
        if (NUMBER.matcher(text).matches()) {
            if (text.contains(".")) {
                return "double";
            }
            try {
                Integer.parseInt(text);
                return "int";
            } catch (NumberFormatException e) {
                return "bigint";
            }
        }
        Matcher parse = PARSE_FUNCTION.matcher(text);
        if (parse.matches()) {
            String format = parse.group(1);
            return format.contains("yy") && format.contains("mm") ? "timestamp"
                    : format.contains("yy") ? "date" : format.contains("mm") ? "time" : null;
        }
        if (text.toLowerCase(Locale.ROOT).matches("(?s)^from_unixtime\\s*\\(.*\\)$")) {
            return "string";
        }
        if (PATH.matcher(text).matches()) {
            Field field = resolve(text, byName);
            return field == null ? null : field.type();
        }
        return null;
    }

    /**
     * @return whether a type written in the config is the schema type of the column, or can not be it: a date string
     *         is not parsed as a timestamp and true / false not as an integer, they are converted by the sink
     */
    static boolean exact(String fieldType, String columnType, Family from, Family to) {
        if (from == Family.DATE && to == Family.TIMESTAMP || from == Family.BOOLEAN && to == Family.INTEGER) {
            return true;
        }
        String expected = SeatunnelTypes.of(columnType);
        return expected == null || SeatunnelTypes.normalize(expected).equals(SeatunnelTypes.normalize(fieldType));
    }

    /**
     * @return the fields reaching a plugin, null when they can not be known
     */
    private static List<Field> upstream(Plugin plugin, List<Plugin> plugins, List<ObjectDescription> sourceTables,
                                        int depth) {
        if (depth > 10) {
            return null;
        }
        if (plugin.inputs().isEmpty()) {
            List<Plugin> sources = plugins.stream().filter(item -> item.section().equals("source"))
                    .collect(Collectors.toList());
            boolean transforms = plugins.stream().anyMatch(item -> item.section().equals("transform"));
            return sources.size() == 1 && !transforms ? sourceFields(sources.get(0), sourceTables) : null;
        }
        // several inputs (e.g. TableMerge): the same fields from each of them
        List<Field> fields = null;
        for (String input : plugin.inputs()) {
            Plugin producer = plugins.stream().filter(item -> item != plugin && item.outputs().contains(input))
                    .findFirst().orElse(null);
            List<Field> produced = producer == null ? null : produced(producer, plugins, sourceTables, depth);
            if (produced == null || fields != null && !sameNames(fields, produced)) {
                return null;
            }
            if (fields == null) {
                fields = produced;
            }
        }
        return fields;
    }

    /**
     * @return the fields a source or a transform produces, null when they can not be known
     */
    private static List<Field> produced(Plugin producer, List<Plugin> plugins, List<ObjectDescription> sourceTables,
                                        int depth) {
        if (producer.section().equals("source")) {
            return sourceFields(producer, sourceTables);
        }
        List<Field> input = upstream(producer, plugins, sourceTables, depth + 1);
        if (input == null) {
            return null;
        }
        String name = producer.name().toLowerCase(Locale.ROOT);
        if (KEEPING_FIELDS.contains(name)) {
            return input;
        }
        switch (name) {
            case "sql":
                String query = string(producer.config(), "query");
                return query == null ? null : selectList(query, input);
            case "fieldmapper":
                return fieldMapper(producer.config(), input);
            case "filter":
                return filter(producer.config(), input);
            case "copy":
                return copy(producer.config(), input);
            case "metadata":
                return metadata(producer.config(), input);
            default:
                return null;
        }
    }

    private static boolean sameNames(List<Field> a, List<Field> b) {
        Set<String> left = a.stream().map(field -> field.name().toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        Set<String> right = b.stream().map(field -> field.name().toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        return left.equals(right);
    }

    /**
     * The Filter transform: the include_fields, or the fields without the exclude_fields
     */
    private static List<Field> filter(Config config, List<Field> input) {
        try {
            if (config.hasPath("include_fields")) {
                Set<String> include = config.getStringList("include_fields").stream()
                        .map(name -> name.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
                return input.stream().filter(field -> include.contains(field.name().toLowerCase(Locale.ROOT)))
                        .collect(Collectors.toList());
            }
            if (config.hasPath("exclude_fields")) {
                Set<String> exclude = config.getStringList("exclude_fields").stream()
                        .map(name -> name.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
                return input.stream().filter(field -> !exclude.contains(field.name().toLowerCase(Locale.ROOT)))
                        .collect(Collectors.toList());
            }
            return input;
        } catch (ConfigException e) {
            return null;
        }
    }

    /**
     * The Copy transform: the fields, then the copies, {@code fields { copy = field }} or src_field / dest_field
     */
    private static List<Field> copy(Config config, List<Field> input) {
        Map<String, Field> byName = byName(input);
        List<Field> fields = new ArrayList<>(input);
        try {
            if (config.hasPath("fields")) {
                for (Map.Entry<String, ConfigValue> entry : config.getObject("fields").entrySet()) {
                    Field source = byName.get(String.valueOf(entry.getValue().unwrapped()).toLowerCase(Locale.ROOT));
                    fields.add(source == null ? new Field(entry.getKey(), null) : source.withName(entry.getKey()));
                }
                return fields;
            }
            String from = string(config, "src_field");
            String to = string(config, "dest_field");
            if (from == null || to == null) {
                return null;
            }
            Field source = byName.get(from.toLowerCase(Locale.ROOT));
            fields.add(source == null ? new Field(to, null) : source.withName(to));
            return fields;
        } catch (ConfigException e) {
            return null;
        }
    }

    /**
     * The Metadata transform: the fields, then the metadata, {@code metadata_fields { Table = src_table }}
     */
    private static List<Field> metadata(Config config, List<Field> input) {
        if (!config.hasPath("metadata_fields")) {
            return input;
        }
        List<Field> fields = new ArrayList<>(input);
        try {
            for (Map.Entry<String, ConfigValue> entry : config.getObject("metadata_fields").entrySet()) {
                String key = entry.getKey().toLowerCase(Locale.ROOT);
                fields.add(new Field(String.valueOf(entry.getValue().unwrapped()),
                        STRING_METADATA.contains(key) ? "string" : null));
            }
            return fields;
        } catch (ConfigException e) {
            return null;
        }
    }

    private static List<Field> sourceFields(Plugin source, List<ObjectDescription> sourceTables) {
        Config config = source.config();
        boolean jdbc = source.name().equalsIgnoreCase("Jdbc");
        // a multi-table source: the same fields in each table
        List<Config> tables = new ArrayList<>(configList(config, "tables_configs"));
        tables.addAll(configList(config, "table_list"));
        if (!tables.isEmpty()) {
            List<Field> fields = null;
            for (Config table : tables) {
                List<Field> tableFields = schemaFields(table);
                if (tableFields == null && jdbc) {
                    String tablePath = string(table, "table_path");
                    ObjectDescription described = tablePath == null ? null : table(sourceTables, tablePath);
                    tableFields = described == null ? null : columns(described);
                }
                if (tableFields == null || fields != null && !sameNames(fields, tableFields)) {
                    return null;
                }
                if (fields == null) {
                    fields = tableFields;
                }
            }
            return fields;
        }
        List<Field> schema = schemaFields(config);
        if (schema != null) {
            return schema;
        }
        if (!jdbc) {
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

    /**
     * @return the fields of the {@code schema} of a plugin or of a table of it, null without a schema
     */
    private static List<Field> schemaFields(Config config) {
        try {
            if (config.hasPath("schema.columns")) {
                List<Field> fields = new ArrayList<>();
                for (Config column : config.getConfigList("schema.columns")) {
                    fields.add(Field.declared(string(column, "name"), string(column, "type"), null));
                }
                return fields.stream().anyMatch(field -> field.name() == null) ? null : fields;
            }
            if (config.hasPath("schema.fields")) {
                return objectFields(config.getObject("schema.fields"));
            }
        } catch (ConfigException e) {
            return null;
        }
        return null;
    }

    /**
     * @return the fields of {@code fields { a = "int", data { b = "string" } }}, a nested object is a row
     */
    private static List<Field> objectFields(ConfigObject object) {
        List<Field> fields = new ArrayList<>();
        for (Map.Entry<String, ConfigValue> entry : object.entrySet()) {
            ConfigValue value = entry.getValue();
            if (value.valueType() == ConfigValueType.STRING) {
                fields.add(Field.declared(entry.getKey(), (String) value.unwrapped(), null));
            } else if (value.valueType() == ConfigValueType.OBJECT) {
                fields.add(Field.declared(entry.getKey(), "row", objectFields((ConfigObject) value)));
            } else {
                fields.add(new Field(entry.getKey(), "row"));
            }
        }
        return fields;
    }

    private static List<Config> configList(Config config, String path) {
        try {
            return config.hasPath(path) ? new ArrayList<>(config.getConfigList(path)) : new ArrayList<>();
        } catch (ConfigException e) {
            return new ArrayList<>();
        }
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
        Map<String, Field> byName = byName(input);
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
                if (cast.matches()) {
                    fields.add(Field.declared(name, cast.group(2), null));
                } else {
                    Field field = PATH.matcher(source).matches() ? resolve(source, byName) : null;
                    fields.add(field == null ? new Field(name, null) : field.withName(name));
                }
                continue;
            }
            if (!PATH.matcher(expression).matches()) {
                return null;
            }
            List<String> parts = parts(expression);
            String name = parts.get(parts.size() - 1);
            Field field = resolve(expression, byName);
            fields.add(field == null ? new Field(name, null) : field.withName(name));
        }
        return fields;
    }

    /**
     * @param path {@code id}, {@code data.id}, {@code t.data.id} with the alias of the table, or
     *             {@code metadata.`commit-timestamp`}
     * @return the field, null when it is not known
     */
    private static Field resolve(String path, Map<String, Field> byName) {
        List<String> parts = parts(path);
        Field field = lookup(byName, parts);
        if (field == null && parts.size() > 1) {
            // the first part is the alias of the table
            field = lookup(byName, parts.subList(1, parts.size()));
        }
        if (field == null) {
            field = byName.get(parts.get(parts.size() - 1).toLowerCase(Locale.ROOT));
        }
        return field;
    }

    private static Field lookup(Map<String, Field> byName, List<String> parts) {
        Field field = byName.get(parts.get(0).toLowerCase(Locale.ROOT));
        for (int i = 1; i < parts.size() && field != null; i++) {
            String part = parts.get(i);
            field = field.children() == null ? null
                    : field.children().stream().filter(child -> child.name().equalsIgnoreCase(part)).findFirst()
                            .orElse(null);
        }
        return field;
    }

    private static List<String> parts(String path) {
        List<String> parts = new ArrayList<>();
        Matcher matcher = PATH_PART.matcher(path);
        while (matcher.find()) {
            parts.add(matcher.group().replaceAll("^[`\"]|[`\"]$", ""));
        }
        return parts;
    }

    private static Map<String, Field> byName(List<Field> fields) {
        Map<String, Field> byName = new LinkedHashMap<>();
        fields.forEach(field -> byName.putIfAbsent(field.name().toLowerCase(Locale.ROOT), field));
        return byName;
    }

    /**
     * @return whether the decimal column has less digits before or after the point than the decimal field
     */
    static boolean narrower(String columnType, String fieldType) {
        Matcher column = DECIMAL_TYPE.matcher(columnType == null ? "" : columnType.trim());
        Matcher field = DECIMAL_TYPE.matcher(fieldType == null ? "" : fieldType.trim());
        if (!column.find() || !field.find()) {
            return false;
        }
        int columnPrecision = Integer.parseInt(column.group(1));
        int columnScale = column.group(2) == null ? 0 : Integer.parseInt(column.group(2));
        int fieldPrecision = Integer.parseInt(field.group(1));
        int fieldScale = field.group(2) == null ? 0 : Integer.parseInt(field.group(2));
        return fieldPrecision - fieldScale > columnPrecision - columnScale || fieldScale > columnScale;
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
                    fields.add(field.withName((String) target.unwrapped()));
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
