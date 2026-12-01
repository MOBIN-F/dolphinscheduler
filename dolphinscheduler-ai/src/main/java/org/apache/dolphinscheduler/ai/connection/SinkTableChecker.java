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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
    /** A field path in an expression, not the name of a function */
    private static final Pattern REFERENCE =
            Pattern.compile("(?<![\\w`.$])(" + PART + "(?:\\s*\\.\\s*" + PART + ")*)(?![\\w`$])(?!\\s*[(.])");
    private static final int MAX_EXPRESSION = 200;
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
    record Field(String name, String type, List<Field> children, boolean declared, FieldLineage.SourceField origin,
            List<FieldLineage.Step> steps) {

        Field(String name, String type) {
            this(name, type, null, false, null, List.of());
        }

        Field(String name, String type, List<Field> children) {
            this(name, type, children, false, null, List.of());
        }

        Field(String name, String type, List<Field> children, boolean declared) {
            this(name, type, children, declared, null, List.of());
        }

        static Field declared(String name, String type, List<Field> children) {
            return new Field(name, type, children, true);
        }

        /**
         * @return the same field with another name, e.g. after a rename
         */
        Field withName(String other) {
            return new Field(other, type, children, declared, origin, steps);
        }

        /**
         * @return the field after a step of a transform, e.g. a rename or a conversion
         */
        Field then(String newName, String newType, boolean newDeclared, FieldLineage.Step step) {
            List<FieldLineage.Step> all = new ArrayList<>(steps);
            all.add(step);
            return new Field(newName, newType, Objects.equals(newType, type) ? children : null, newDeclared, origin,
                    all);
        }

        /**
         * @return a field computed by a transform, without a source field
         */
        static Field computed(String name, String type, boolean declared, FieldLineage.Step step) {
            return new Field(name, type, null, declared, null, List.of(step));
        }
    }

    /**
     * @param connections the keys of the registered connections the plugin references, {@code ${stconn.<key>...}}
     */
    private record Plugin(String section, String name, Config config, String location, List<String> inputs,
                          List<String> outputs, List<String> connections) {
    }

    private static final Pattern CONNECTION_REFERENCE = Pattern.compile("\\$\\{stconn\\.([\\w-]+)\\.");

    private SinkTableChecker() {
    }

    public static List<ValidationIssue> check(String configText, List<ConnectionSelection> selections) {
        List<ValidationIssue> issues = new ArrayList<>();
        if (selections == null) {
            selections = List.of();
        }
        List<Plugin> plugins = parse(configText);
        if (plugins == null) {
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
        // The times with a time zone declared as timestamp, the json format of SeaTunnel can not parse them
        for (Plugin source : plugins) {
            if (source.section().equals("source")) {
                List<Config> schemas = new ArrayList<>(configList(source.config(), "tables_configs"));
                schemas.add(source.config());
                for (Config schema : schemas) {
                    List<Field> declared = schemaFields(schema);
                    if (declared != null) {
                        checkZonedTimestamps(source, declared, List.of(), notes, issues);
                    }
                }
            }
        }
        for (Plugin sink : plugins) {
            String query = sink.section().equals("sink") ? string(sink.config(), "query") : null;
            List<Field> fields = query == null ? null : upstream(sink, plugins, sourceTables, 0);
            if (fields != null) {
                checkCustomQuery(sink, query, fields, issues);
            }
            // the time of the write in the INSERT of a custom query
            Insert insert = query == null ? null : parseInsert(query);
            ObjectDescription table = insert == null ? null : targetTable(insert.table(), selections);
            String ingestion = table == null ? null : ConnectionSelection.ingestionColumn(List.of(table));
            if (ingestion != null && insert.columns() != null
                    && insert.columns().stream().noneMatch(column -> column.equalsIgnoreCase(ingestion))) {
                issues.add(missingIngestion(sink, table.object(), ingestion));
            }
        }
        if (selections.stream().noneMatch(SinkTableChecker::checked)) {
            return issues;
        }
        for (Plugin sink : plugins) {
            if (!sink.section().equals("sink")) {
                continue;
            }
            ObjectDescription target = target(sink, selections);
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
                String ingestion = ConnectionSelection.ingestionColumn(List.of(target));
                if (ingestion != null && fields.stream().noneMatch(field -> field.name().equals(ingestion))) {
                    issues.add(missingIngestion(sink, target.object(), ingestion));
                }
            }
        }
        return issues;
    }

    /**
     * The fields of the config from the sources to the sinks, for the user: the columns of each sink with the source
     * field writing them, the transforms on the way and whether the types fit. Nothing is connected, the structures
     * come from the config and the descriptions of the selected objects.
     */
    public static FieldLineage lineage(String configText, List<ConnectionSelection> selections) {
        List<ConnectionSelection> selected = selections == null ? List.of() : selections;
        List<Plugin> plugins = parse(configText);
        if (plugins == null) {
            return new FieldLineage(List.of(), List.of("the config can not be parsed, fix its syntax first"));
        }
        List<ObjectDescription> sourceTables = selected.stream()
                .filter(selection -> selection.role() == Role.SOURCE)
                .flatMap(selection -> selection.descriptions().stream()).collect(Collectors.toList());
        Map<String, String> formats = notes(sourceTables);
        List<FieldLineage.SourceField> all = allSourceFields(plugins, sourceTables, selected);
        List<String> notes = new ArrayList<>();
        List<FieldLineage.SinkLineage> sinks = new ArrayList<>();
        for (Plugin sink : plugins) {
            if (!sink.section().equals("sink")) {
                continue;
            }
            String query = string(sink.config(), "query");
            boolean postgresStrings = Optional.ofNullable(string(sink.config(), "url"))
                    .map(url -> url.toLowerCase(Locale.ROOT).contains("stringtype=unspecified")).orElse(false);
            List<Field> fields = upstream(sink, plugins, sourceTables, 0);
            if (fields == null) {
                notes.add(sink.name() + " (" + sink.location() + "): " + unknownReason(sink, plugins, sourceTables));
            }
            if (query != null) {
                sinks.add(customQueryLineage(sink, query, fields, selected, formats, postgresStrings, all, notes));
                continue;
            }
            ObjectDescription target = target(sink, selected);
            List<FieldLineage.ColumnMapping> columns = target != null
                    ? mapColumns(target, fields, formats, postgresStrings)
                    : fieldRows(fields);
            List<FieldLineage.SourceField> unwritten = fields == null ? List.of() : unwritten(all, fields);
            sinks.add(new FieldLineage.SinkLineage(sink.name(), sink.location(), written(sink),
                    connection(sink), tableObject(sink, null), target != null, "columns", columns, unwritten,
                    fields != null));
        }
        if (sinks.isEmpty()) {
            notes.add("no sink found in the config");
        }
        return new FieldLineage(sinks, notes);
    }

    /** {@code INSERT INTO <table> [(<columns>)] VALUES (<values>)}, the clauses after it are kept */
    private static final Pattern INSERT = Pattern.compile(
            "(?is)^\\s*insert\\s+into\\s+([`\"\\w$.]+)\\s*(\\((.*?)\\))?\\s*values\\s*\\(");
    private static final Pattern NAMED_PARAMETER = Pattern.compile("(?<![:\\w]):([A-Za-z_]\\w*)");

    /**
     * An INSERT of a custom query of a Jdbc sink.
     *
     * @param columns the columns, null without a column list
     * @param values  the values, one per column
     */
    record Insert(String table, List<String> columns, List<String> values) {
    }

    /**
     * @return the INSERT of a query, null for another statement or when it can not be read
     */
    static Insert parseInsert(String query) {
        Matcher matcher = INSERT.matcher(query);
        if (!matcher.find()) {
            return null;
        }
        int open = matcher.end() - 1;
        int close = closing(query, open);
        if (close < 0) {
            return null;
        }
        List<String> columns = matcher.group(3) == null ? null
                : splitTopLevel(matcher.group(3)).stream().map(name -> name.trim().replaceAll("^[`\"]|[`\"]$", ""))
                        .collect(Collectors.toList());
        List<String> values = splitTopLevel(query.substring(open + 1, close)).stream().map(String::trim)
                .collect(Collectors.toList());
        return new Insert(matcher.group(1).replaceAll("[`\"]", ""), columns, values);
    }

    /**
     * @return the index of the parenthesis closing the one at the index, -1 when there is none
     */
    private static int closing(String text, int open) {
        int depth = 0;
        char quote = 0;
        for (int i = open; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i;
            }
        }
        return -1;
    }

    /**
     * @return the number of {@code ?} of a SQL text, not the ones in the strings
     */
    private static int placeholders(String text) {
        int count = 0;
        char quote = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '?') {
                count++;
            }
        }
        return count;
    }

    /**
     * @return the {@code :name} parameters of a SQL text, not the ones in the strings nor the {@code ::type} casts
     */
    private static List<String> namedParameters(String text) {
        Matcher matcher = NAMED_PARAMETER.matcher(text.replaceAll("'(?:[^']|'')*'", "''"));
        List<String> names = new ArrayList<>();
        while (matcher.find()) {
            names.add(matcher.group(1));
        }
        return names;
    }

    /**
     * The columns written by the custom query of a Jdbc sink. SeaTunnel binds the fields to the {@code ?} by their
     * position, or to the {@code :name} by their name when the query has no {@code ?}.
     */
    private static FieldLineage.SinkLineage customQueryLineage(Plugin sink, String query, List<Field> fields,
                                                               List<ConnectionSelection> selections,
                                                               Map<String, String> formats, boolean postgresStrings,
                                                               List<FieldLineage.SourceField> all, List<String> notes) {
        // the same test as SeaTunnel
        boolean positional = query.contains("?");
        String binding = positional ? "positional" : "named";
        Insert insert = parseInsert(query);
        ObjectDescription target = insert == null ? null : targetTable(insert.table(), selections);
        String table = insert == null ? written(sink) : insert.table();
        if (fields == null) {
            return new FieldLineage.SinkLineage(sink.name(), sink.location(), table, connection(sink),
                    tableObject(sink, insert), target != null, binding, List.of(), List.of(), false);
        }
        Map<String, Field> byName = byName(fields);
        List<FieldLineage.ColumnMapping> rows = new ArrayList<>();
        Set<Field> bound = new HashSet<>();
        Set<String> written = new HashSet<>();
        if (insert == null) {
            notes.add(sink.name() + " (" + sink.location() + "): the query is not an INSERT ... VALUES, the fields are "
                    + "listed with their parameters, not with the columns");
            int index = 0;
            for (Field field : fields) {
                index++;
                String parameter = positional ? "?" + index : ":" + field.name();
                boolean used = positional ? index <= placeholders(query)
                        : namedParameters(query).contains(field.name());
                Field step = field.then(field.name(), field.type(), field.declared(),
                        new FieldLineage.Step(sink.name(), "bind", parameter, field.type()));
                rows.add(new FieldLineage.ColumnMapping(parameter, null, null, false, false, step.origin(),
                        step.steps(), step.type(), used ? FieldLineage.Status.CONVERTED
                                : FieldLineage.Status.NOT_A_COLUMN,
                        used ? null : "no parameter of the query gets it"));
                if (used) {
                    bound.add(field);
                }
            }
        } else {
            int next = 0;
            for (int i = 0; i < insert.values().size(); i++) {
                String value = insert.values().get(i);
                String columnName = insert.columns() != null && i < insert.columns().size() ? insert.columns().get(i)
                        : target != null && insert.columns() == null && i < target.fields().size()
                                ? target.fields().get(i).name()
                                : "#" + (i + 1);
                written.add(columnName.toLowerCase(Locale.ROOT));
                DescribedField column = target == null ? null : column(target, columnName);
                Field field = null;
                String parameter = null;
                String note = null;
                int count = placeholders(value);
                List<String> names = namedParameters(value);
                if (positional && count == 1) {
                    parameter = "?" + (next + 1);
                    field = next < fields.size() ? fields.get(next) : null;
                    next++;
                    if (field != null && !field.name().equalsIgnoreCase(columnName)) {
                        note = "the field '" + field.name() + "' is written to the column '" + columnName
                                + "' by its position, check the order";
                    }
                } else if (positional && count > 1) {
                    // several parameters in one value: not derived
                    next += count;
                } else if (!positional && names.size() == 1) {
                    parameter = ":" + names.get(0);
                    field = byName.get(names.get(0).toLowerCase(Locale.ROOT));
                }
                if (parameter != null && field == null) {
                    rows.add(new FieldLineage.ColumnMapping(columnName, column == null ? null : column.type(),
                            column == null ? null : SeatunnelTypes.of(column.type()),
                            column != null && column.primaryKey(), column != null && column.required(), null,
                            List.of(), null, FieldLineage.Status.MISSING_REQUIRED, positional
                                    ? "no field for the parameter " + parameter + ": " + fields.size()
                                            + " fields reach the sink, the job fails"
                                    : "no field " + parameter.substring(1) + ": the job fails when it starts"));
                    continue;
                }
                if (field == null) {
                    // a value computed by the query
                    FieldLineage.Step step = new FieldLineage.Step(sink.name(), "expression",
                            value.length() > MAX_EXPRESSION ? value.substring(0, MAX_EXPRESSION) + "..." : value,
                            null);
                    rows.add(new FieldLineage.ColumnMapping(columnName, column == null ? null : column.type(),
                            column == null ? null : SeatunnelTypes.of(column.type()),
                            column != null && column.primaryKey(), column != null && column.required(), null,
                            List.of(step), null, FieldLineage.Status.CONVERTED, "computed by the query"));
                    continue;
                }
                bound.add(field);
                // the parameter in an expression, e.g. ?::timestamp, is converted by the database
                boolean converted = !value.equals("?") && !value.startsWith(":");
                Field step = field.then(field.name(), converted ? null : field.type(), field.declared(),
                        new FieldLineage.Step(sink.name(), converted ? "convert" : "bind",
                                converted ? value : parameter, null));
                FieldLineage.ColumnMapping row = column != null
                        ? judged(column, step, formats, postgresStrings, note)
                        : new FieldLineage.ColumnMapping(columnName, null, null, false, false, step.origin(),
                                step.steps(), step.type(), FieldLineage.Status.CONVERTED, note);
                // another name at the same position: probably in the wrong order, the type problems first
                if (note != null && (row.status() == FieldLineage.Status.OK
                        || row.status() == FieldLineage.Status.CONVERTED)) {
                    row = new FieldLineage.ColumnMapping(row.column(), row.columnType(), row.schemaType(),
                            row.primaryKey(), row.required(), row.source(), row.steps(), row.fieldType(),
                            FieldLineage.Status.NAME_MISMATCH, row.message());
                }
                rows.add(row);
            }
            if (positional && placeholders(query) > next) {
                notes.add(sink.name() + " (" + sink.location() + "): the query has " + placeholders(query)
                        + " parameters, " + next + " of them in the VALUES");
            }
            if (target != null) {
                for (DescribedField column : target.fields()) {
                    if (!written.contains(column.name().toLowerCase(Locale.ROOT))) {
                        rows.add(missing(column, "not in the INSERT of the query"));
                    }
                }
            }
        }
        for (Field field : fields) {
            if (!bound.contains(field) && insert != null) {
                rows.add(new FieldLineage.ColumnMapping(field.name(), null, null, false, false, field.origin(),
                        field.steps(), field.type(), FieldLineage.Status.NOT_A_COLUMN, positional
                                ? "no ? of the query for it: the parameters and the fields differ, the job fails"
                                : "no :" + field.name() + " in the query, it is not written"));
            }
        }
        List<Field> writtenFields = fields.stream().filter(bound::contains).collect(Collectors.toList());
        return new FieldLineage.SinkLineage(sink.name(), sink.location(), table, connection(sink),
                tableObject(sink, insert), target != null, binding, rows, unwritten(all, writtenFields), true);
    }

    /**
     * @return the column of the table, the exact name first: PostgreSQL folds the names which are not quoted
     */
    private static DescribedField column(ObjectDescription table, String name) {
        return table.fields().stream().filter(field -> field.name().equals(name)).findFirst()
                .orElseGet(() -> table.fields().stream().filter(field -> field.name().equalsIgnoreCase(name))
                        .findFirst().orElse(null));
    }

    /**
     * @return the existing table of the given name with its structure, null when it is not known
     */
    private static ObjectDescription targetTable(String table, List<ConnectionSelection> selections) {
        return selections.stream().filter(SinkTableChecker::checked)
                .flatMap(selection -> selection.descriptions().stream())
                .filter(description -> lastPart(description.object()).equalsIgnoreCase(lastPart(table)))
                .findFirst().orElse(null);
    }

    private static ValidationIssue missingIngestion(Plugin sink, String table, String column) {
        return ValidationIssue.error(sink.location(), "the table " + table + " has the column " + column + ", the "
                + "time of the write: add NOW() AS " + column + " to the Sql transform (SELECT *, NOW() AS " + column
                + " FROM ... without one)" + (string(sink.config(), "query") != null
                        ? " and the column with its ? to the INSERT of the query"
                        : ""));
    }

    /**
     * The parameters of the custom query of a Jdbc sink: SeaTunnel binds the fields to the {@code ?} by their
     * position, a different number fails the job; without {@code ?}, a {@code :name} which is not a field fails it.
     */
    private static void checkCustomQuery(Plugin sink, String query, List<Field> fields, List<ValidationIssue> issues) {
        if (query.contains("?")) {
            int count = placeholders(query);
            if (count != fields.size()) {
                issues.add(ValidationIssue.error(sink.location(), "the query has " + count + " ? but " + fields.size()
                        + " fields reach the sink: SeaTunnel binds the fields to the ? by their position, write one ? "
                        + "per field in their order (" + fields.stream().map(Field::name)
                                .collect(Collectors.joining(", "))
                        + ")"));
                return;
            }
            Insert insert = parseInsert(query);
            if (insert == null || insert.columns() == null) {
                return;
            }
            List<String> moved = new ArrayList<>();
            int next = 0;
            for (int i = 0; i < insert.values().size() && i < insert.columns().size(); i++) {
                int parameters = placeholders(insert.values().get(i));
                if (parameters == 1 && next < fields.size()
                        && !fields.get(next).name().equalsIgnoreCase(insert.columns().get(i))) {
                    moved.add(fields.get(next).name() + " -> " + insert.columns().get(i));
                }
                next += parameters;
            }
            if (!moved.isEmpty()) {
                issues.add(ValidationIssue.warning(sink.location(), "the fields are written to the columns of the "
                        + "INSERT by their position, some names differ: " + String.join(", ", moved.subList(0,
                                Math.min(5, moved.size())))
                        + (moved.size() > 5 ? " ..." : "") + "; put the fields of the select list in the order of "
                        + "the columns"));
            }
            return;
        }
        Set<String> names = fields.stream().map(Field::name).collect(Collectors.toSet());
        List<String> unknown = namedParameters(query).stream().filter(name -> !names.contains(name)).distinct()
                .collect(Collectors.toList());
        if (!unknown.isEmpty()) {
            issues.add(ValidationIssue.error(sink.location(), "the parameters " + unknown.stream()
                    .map(name -> ":" + name).collect(Collectors.joining(", ")) + " of the query are not fields "
                    + "reaching the sink, the job fails when it starts (fields: " + String.join(", ", names) + ")"));
        }
    }

    /**
     * @return the registered connection a sink uses, null when it references none or several
     */
    private static String connection(Plugin sink) {
        return sink.connections().size() == 1 ? sink.connections().get(0) : null;
    }

    /**
     * @return the table a Jdbc sink writes as {@code database.table} or {@code schema.table}, the name to read its
     *         structure with; null when it is not known
     */
    private static String tableObject(Plugin sink, Insert insert) {
        if (!sink.name().equalsIgnoreCase("Jdbc")) {
            return null;
        }
        String table = insert != null ? insert.table() : string(sink.config(), "table");
        if (table == null || table.contains(TOKEN)) {
            return null;
        }
        List<String> parts = List.of(table.split("\\."));
        if (parts.size() >= 2) {
            return parts.get(parts.size() - 2) + "." + parts.get(parts.size() - 1);
        }
        String url = string(sink.config(), "url");
        if (url != null && url.startsWith("jdbc:postgresql")) {
            return "public." + table;
        }
        String database = string(sink.config(), "database");
        return database == null || database.contains(TOKEN) ? null : database + "." + table;
    }

    /**
     * @return the table, topic or path a sink writes, the task parameters as ${...}
     */
    private static String written(Plugin sink) {
        for (String key : List.of("table", "topic", "path", "index", "database")) {
            String value = string(sink.config(), key);
            if (value != null) {
                return value.replace(TOKEN, "${...}");
            }
        }
        return null;
    }

    /**
     * The columns of an existing table: the field writing each of them and whether its type fits, then the fields
     * which are not columns.
     */
    private static List<FieldLineage.ColumnMapping> mapColumns(ObjectDescription target, List<Field> fields,
                                                               Map<String, String> formats,
                                                               boolean postgresStrings) {
        List<FieldLineage.ColumnMapping> rows = new ArrayList<>();
        List<Field> left = fields == null ? new ArrayList<>() : new ArrayList<>(fields);
        for (DescribedField column : target.fields()) {
            String schemaType = SeatunnelTypes.of(column.type());
            if (fields == null) {
                rows.add(new FieldLineage.ColumnMapping(column.name(), column.type(), schemaType, column.primaryKey(),
                        column.required(), null, List.of(), null, FieldLineage.Status.UNKNOWN,
                        "the fields reaching the sink are not known"));
                continue;
            }
            Field field = left.stream().filter(item -> item.name().equals(column.name())).findFirst().orElse(null);
            if (field == null) {
                Field other = left.stream().filter(item -> item.name().equalsIgnoreCase(column.name())).findFirst()
                        .orElse(null);
                if (other != null) {
                    left.remove(other);
                    rows.add(row(column, schemaType, other, FieldLineage.Status.NOT_A_COLUMN,
                            "the field '" + other.name() + "' must have the exact name of the column"));
                    continue;
                }
                rows.add(missing(column, "no field writes it"));
                continue;
            }
            left.remove(field);
            rows.add(judged(column, field, formats, postgresStrings, null));
        }
        for (Field field : left) {
            rows.add(new FieldLineage.ColumnMapping(field.name(), null, null, false, false, field.origin(),
                    field.steps(), field.type(), FieldLineage.Status.NOT_A_COLUMN,
                    "not a column of " + target.object() + ": rename it to a column or do not write it"));
        }
        return rows;
    }

    /**
     * @param postgresStrings PostgreSQL with stringtype=unspecified: it converts a string to the type of the column
     * @param note            e.g. the field is written to the column by its position
     * @return the column written by the field, whether its type fits
     */
    private static FieldLineage.ColumnMapping judged(DescribedField column, Field field, Map<String, String> formats,
                                                     boolean postgresStrings, String note) {
        String schemaType = SeatunnelTypes.of(column.type());
        TypeVerdict verdict = typeVerdict(field, column);
        if (postgresStrings && family(field.type(), false) == Family.STRING
                && (verdict == TypeVerdict.INCOMPATIBLE || verdict == TypeVerdict.NOT_EXACT)) {
            return row(column, schemaType, field, FieldLineage.Status.CONVERTED,
                    join("the string is converted to " + column.type() + " by PostgreSQL (stringtype=unspecified)",
                            note));
        }
        String message = null;
        FieldLineage.Status status;
        switch (verdict) {
            case INCOMPATIBLE:
                status = FieldLineage.Status.TYPE_MISMATCH;
                String path = field.origin() == null ? SqlConversions.sqlName(field.name())
                        : SqlConversions.sqlPath(List.of(field.origin().path().split("\\.")));
                String conversion = schemaType == null ? null
                        : SqlConversions.expression(path, field.type(), schemaType,
                                formats.get(field.name().toLowerCase(Locale.ROOT)));
                message = field.type() + " does not fit " + column.type()
                        + (conversion == null ? "" : ", convert it: " + conversion);
                break;
            case NOT_EXACT:
                status = FieldLineage.Status.TYPE_MISMATCH;
                message = "write \"" + schemaType + "\", the schema type of the column, not " + field.type();
                break;
            case NARROWER:
                status = FieldLineage.Status.TYPE_MISMATCH;
                message = "larger values overflow or the decimals are cut";
                break;
            case UNKNOWN:
                status = field.steps().isEmpty() ? FieldLineage.Status.UNKNOWN : FieldLineage.Status.CONVERTED;
                break;
            default:
                status = field.steps().isEmpty() ? FieldLineage.Status.OK : FieldLineage.Status.CONVERTED;
        }
        return row(column, schemaType, field, status, join(message, note));
    }

    /**
     * @return a column no field writes: a default value or a generated column is usually not written, NULL is written
     *         to the other nullable ones, the not null ones fail the job
     */
    private static FieldLineage.ColumnMapping missing(DescribedField column, String why) {
        FieldLineage.Status status;
        String message;
        if (column.hasDefault()) {
            status = FieldLineage.Status.DEFAULTED;
            message = why + ": it gets its default value (or it is generated), usually not written";
        } else if (column.required()) {
            status = FieldLineage.Status.MISSING_REQUIRED;
            message = why + ": not null without a default, the job fails on every row";
        } else {
            status = FieldLineage.Status.MISSING_OPTIONAL;
            message = why + ": it gets NULL";
        }
        return new FieldLineage.ColumnMapping(column.name(), column.type(), SeatunnelTypes.of(column.type()),
                column.primaryKey(), column.required(), null, List.of(), null, status, message);
    }

    private static String join(String first, String second) {
        return first == null ? second : second == null ? first : first + "; " + second;
    }

    private static FieldLineage.ColumnMapping row(DescribedField column, String schemaType, Field field,
                                                  FieldLineage.Status status, String message) {
        return new FieldLineage.ColumnMapping(column.name(), column.type(), schemaType, column.primaryKey(),
                column.required(), field.origin(), field.steps(), field.type(), status, message);
    }

    /**
     * @return the fields reaching a sink without a known table
     */
    private static List<FieldLineage.ColumnMapping> fieldRows(List<Field> fields) {
        if (fields == null) {
            return List.of();
        }
        return fields.stream().map(field -> new FieldLineage.ColumnMapping(field.name(), null, null, false, false,
                field.origin(), field.steps(), field.type(),
                field.type() == null && field.steps().isEmpty() ? FieldLineage.Status.UNKNOWN
                        : field.steps().isEmpty() ? FieldLineage.Status.OK : FieldLineage.Status.CONVERTED,
                null)).collect(Collectors.toList());
    }

    /**
     * @return the fields of the sources: their schema or the selected tables, and the fields of the sampled messages
     */
    private static List<FieldLineage.SourceField> allSourceFields(List<Plugin> plugins,
                                                                  List<ObjectDescription> sourceTables,
                                                                  List<ConnectionSelection> selections) {
        Map<String, FieldLineage.SourceField> all = new LinkedHashMap<>();
        for (Plugin source : plugins) {
            if (!source.section().equals("source")) {
                continue;
            }
            List<Field> fields = sourceFields(source, sourceTables);
            if (fields != null) {
                for (FieldLineage.SourceField field : leaves(fields)) {
                    all.putIfAbsent(field.path().toLowerCase(Locale.ROOT), field);
                }
            }
        }
        for (ConnectionSelection selection : selections) {
            if (selection.role() != Role.SOURCE) {
                continue;
            }
            for (ObjectDescription description : selection.descriptions()) {
                List<String> names = description.fields().stream().map(DescribedField::name)
                        .collect(Collectors.toList());
                for (DescribedField field : description.fields()) {
                    String name = field.name();
                    // the leaves only, not in an array
                    if (name.contains("[") || names.stream().anyMatch(other -> other.startsWith(name + "."))) {
                        continue;
                    }
                    all.putIfAbsent(name.toLowerCase(Locale.ROOT),
                            new FieldLineage.SourceField(selection.connector(), name, field.type()));
                }
            }
        }
        return new ArrayList<>(all.values());
    }

    /**
     * @return the source fields of the fields, the nested ones of a row instead of the row
     */
    private static List<FieldLineage.SourceField> leaves(List<Field> fields) {
        List<FieldLineage.SourceField> leaves = new ArrayList<>();
        for (Field field : fields) {
            if (field.children() != null && !field.children().isEmpty()) {
                leaves.addAll(leaves(field.children()));
            } else if (field.origin() != null) {
                leaves.add(field.origin());
            }
        }
        return leaves;
    }

    /**
     * @return the source fields no field reaching the sink comes from
     */
    private static List<FieldLineage.SourceField> unwritten(List<FieldLineage.SourceField> all, List<Field> fields) {
        Set<String> written = new HashSet<>();
        for (Field field : fields) {
            if (field.origin() != null) {
                written.add(field.origin().path().toLowerCase(Locale.ROOT));
            }
        }
        return all.stream().filter(source -> {
            String path = source.path().toLowerCase(Locale.ROOT);
            // a row written as a whole writes its fields
            return written.stream().noneMatch(item -> item.equals(path) || path.startsWith(item + "."));
        }).collect(Collectors.toList());
    }

    /**
     * @return why the fields reaching a sink can not be derived
     */
    private static String unknownReason(Plugin sink, List<Plugin> plugins, List<ObjectDescription> sourceTables) {
        Plugin plugin = sink;
        for (int depth = 0; depth < 10; depth++) {
            if (plugin.inputs().isEmpty()) {
                long sources = plugins.stream().filter(item -> item.section().equals("source")).count();
                boolean transforms = plugins.stream().anyMatch(item -> item.section().equals("transform"));
                if (sources != 1 || transforms) {
                    return "no plugin_input: with several plugins, set plugin_input to see the fields";
                }
                Plugin source = plugins.stream().filter(item -> item.section().equals("source")).findFirst().get();
                return "the source " + source.name() + " has no schema and no selected table, its fields are not "
                        + "known";
            }
            Plugin current = plugin;
            String input = plugin.inputs().get(0);
            Plugin producer = plugins.stream().filter(item -> item != current && item.outputs().contains(input))
                    .findFirst().orElse(null);
            if (producer == null) {
                return "no plugin gives the plugin_input \"" + input + "\"";
            }
            if (producer.section().equals("source")) {
                return "the source " + producer.name() + " has no schema and no selected table, its fields are not "
                        + "known";
            }
            String name = producer.name().toLowerCase(Locale.ROOT);
            boolean understood = KEEPING_FIELDS.contains(name)
                    || Set.of("sql", "fieldmapper", "filter", "copy", "metadata").contains(name);
            if (!understood) {
                return "the transform " + producer.name() + " (" + producer.location() + ") is not understood, the "
                        + "fields after it are not known";
            }
            if (upstream(producer, plugins, sourceTables, 0) != null) {
                return "the transform " + producer.name() + " (" + producer.location() + ") can not be read"
                        + (name.equals("sql") ? ": give every expression of the select list a name with AS" : "");
            }
            plugin = producer;
        }
        return "the fields can not be derived";
    }

    /**
     * @return the plugins of the config, null when it can not be parsed
     */
    private static List<Plugin> parse(String configText) {
        List<Plugin> plugins = new ArrayList<>();
        try {
            // The task parameters may be unquoted, they are not resolved
            String text = PARAMETER.matcher(configText).replaceAll(TOKEN);
            List<PluginBlock> blocks = HoconValidator.extractBlocks(text);
            // the same blocks with the parameters, for the references to the connections
            List<PluginBlock> raw = HoconValidator.extractBlocks(configText);
            for (int i = 0; i < blocks.size(); i++) {
                PluginBlock block = blocks.get(i);
                Config config = ConfigFactory.parseString(block.body());
                List<String> connections = new ArrayList<>();
                if (raw.size() == blocks.size() && raw.get(i).name().equals(block.name())) {
                    Matcher reference = CONNECTION_REFERENCE.matcher(raw.get(i).body());
                    while (reference.find()) {
                        if (!connections.contains(reference.group(1))) {
                            connections.add(reference.group(1));
                        }
                    }
                }
                plugins.add(new Plugin(block.section(), block.name(), config, block.location(),
                        labels(config, INPUT_KEYS), labels(config, OUTPUT_KEYS), connections));
            }
            return plugins;
        } catch (ConfigException e) {
            return null;
        }
    }

    /**
     * @return the existing table a sink writes, with its structure; null when it is not known
     */
    private static ObjectDescription target(Plugin sink, List<ConnectionSelection> selections) {
        String table = string(sink.config(), "table");
        if (table == null || table.contains(TOKEN)) {
            return null;
        }
        return selections.stream().filter(SinkTableChecker::checked)
                .flatMap(selection -> selection.descriptions().stream())
                .filter(description -> lastPart(description.object()).equalsIgnoreCase(lastPart(table)))
                .findFirst().orElse(null);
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

    /** Whether the type of a field fits a column */
    enum TypeVerdict {
        OK, INCOMPATIBLE,
        /** a type written in the config which is not the schema type of the column */
        NOT_EXACT,
        /** a decimal with more digits than the column */
        NARROWER, UNKNOWN
    }

    static TypeVerdict typeVerdict(Field field, DescribedField column) {
        Family from = family(field.type(), false);
        Family to = family(column.type(), true);
        if (from == null || to == null) {
            return TypeVerdict.UNKNOWN;
        }
        if (!compatible(from, to)) {
            return TypeVerdict.INCOMPATIBLE;
        }
        if (field.declared() && !exact(field.type(), column.type(), from, to)) {
            return TypeVerdict.NOT_EXACT;
        }
        if (from == Family.DECIMAL && to == Family.DECIMAL && narrower(column.type(), field.type())) {
            return TypeVerdict.NARROWER;
        }
        return TypeVerdict.OK;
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
            TypeVerdict verdict = typeVerdict(field, column);
            if (verdict == TypeVerdict.INCOMPATIBLE) {
                String conversion = schemaType == null ? null
                        : SqlConversions.expression(SqlConversions.sqlName(field.name()), field.type(), schemaType,
                                notes.get(field.name().toLowerCase(Locale.ROOT)));
                issues.add(ValidationIssue.error(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + ": write " + type + " in the source schema if the values can be parsed so, or convert "
                        + "it in a Sql transform" + (conversion == null ? ""
                                : ": " + conversion + " AS "
                                        + SqlConversions.sqlName(column.name()))));
            } else if (verdict == TypeVerdict.NOT_EXACT) {
                // the type of the column, not the type guessed from the messages
                boolean narrower =
                        from == Family.DECIMAL && to == Family.DECIMAL && narrower(column.type(), field.type());
                issues.add(ValidationIssue.error(sink.location(), "the field '" + field.name() + "' is "
                        + field.type() + " but the column of " + target.object() + " is " + column.type()
                        + (narrower ? " (larger values overflow or the decimals are cut)" : "") + ": write " + type
                        + " (the schema type of the column) in the source schema, or in the CAST of the Sql "
                        + "transform"));
            } else if (verdict == TypeVerdict.NARROWER) {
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
     * The fields of a schema declared as timestamp / date / time whose sampled values have a time zone (e.g.
     * 2026-10-06T12:32:04Z) or several formats: the json format of SeaTunnel 2.3.13 parses no time zone, the job fails
     * on the first message. Only checked with the samples of the selected or described objects.
     */
    private static void checkZonedTimestamps(Plugin source, List<Field> fields, List<String> prefix,
                                             Map<String, String> notes, List<ValidationIssue> issues) {
        for (Field field : fields) {
            List<String> path = new ArrayList<>(prefix);
            path.add(field.name());
            if (field.children() != null && !field.children().isEmpty()) {
                checkZonedTimestamps(source, field.children(), path, notes, issues);
                continue;
            }
            SqlConversions.Kind kind = SqlConversions.kind(field.type());
            if (kind != SqlConversions.Kind.TIMESTAMP && kind != SqlConversions.Kind.DATE
                    && kind != SqlConversions.Kind.TIME) {
                continue;
            }
            String name = String.join(".", path);
            String note = notes.get(name.toLowerCase(Locale.ROOT));
            if (note == null) {
                note = notes.get(field.name().toLowerCase(Locale.ROOT));
            }
            if (note == null) {
                continue;
            }
            String target = kind.name().toLowerCase(Locale.ROOT);
            if (note.contains("timestamp with time zone")) {
                String conversion = SqlConversions.expression(SqlConversions.sqlPath(path), "string", target, note);
                issues.add(ValidationIssue.error(source.location(), "the values of '" + name + "' have a time zone "
                        + "(e.g. 2026-10-06T12:32:04Z): the json format of SeaTunnel can not parse them as " + target
                        + ", the job fails on the first message; declare it \"string\" in the schema and convert it "
                        + "in a Sql transform: " + conversion + " AS " + SqlConversions.sqlName(field.name())));
            } else if (note.contains("mixed formats")) {
                issues.add(ValidationIssue.error(source.location(), "the values of '" + name + "' have several "
                        + "formats: the json format of SeaTunnel parses one format of " + target + " per field, the "
                        + "job fails on the other ones; declare it \"string\" in the schema"));
            }
        }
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
                SqlConversions.EpochUnit unit = SqlConversions.EpochUnit.of(note, false);
                String other = unit == SqlConversions.EpochUnit.SECONDS
                        ? ", but the values are epoch seconds (the result is in 1970)"
                        : unit == SqlConversions.EpochUnit.MICROSECONDS || unit == SqlConversions.EpochUnit.NANOSECONDS
                                ? ", but the values are epoch " + unit.name().toLowerCase(Locale.ROOT)
                                        + " (the result is far in the future)"
                                : "";
                issues.add(ValidationIssue.warning(sql.location(), text + " reads epoch milliseconds in the time "
                        + "zone of the SeaTunnel server" + other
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
        if (text.toLowerCase(Locale.ROOT).matches("^(now\\s*\\(\\s*\\)|current_timestamp(\\s*\\(\\s*\\))?)$")) {
            return "timestamp";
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
                return query == null ? null : selectList(producer.name(), query, input);
            case "fieldmapper":
                return fieldMapper(producer.name(), producer.config(), input);
            case "filter":
                return filter(producer.config(), input);
            case "copy":
                return copy(producer.name(), producer.config(), input);
            case "metadata":
                return metadata(producer.name(), producer.config(), input);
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
    private static List<Field> copy(String plugin, Config config, List<Field> input) {
        Map<String, Field> byName = byName(input);
        List<Field> fields = new ArrayList<>(input);
        try {
            if (config.hasPath("fields")) {
                for (Map.Entry<String, ConfigValue> entry : config.getObject("fields").entrySet()) {
                    Field source = byName.get(String.valueOf(entry.getValue().unwrapped()).toLowerCase(Locale.ROOT));
                    String from = String.valueOf(entry.getValue().unwrapped());
                    fields.add(source == null ? new Field(entry.getKey(), null)
                            : source.then(entry.getKey(), source.type(), source.declared(),
                                    new FieldLineage.Step(plugin, "copy", from, source.type())));
                }
                return fields;
            }
            String from = string(config, "src_field");
            String to = string(config, "dest_field");
            if (from == null || to == null) {
                return null;
            }
            Field source = byName.get(from.toLowerCase(Locale.ROOT));
            fields.add(source == null ? new Field(to, null)
                    : source.then(to, source.type(), source.declared(),
                            new FieldLineage.Step(plugin, "copy", from, source.type())));
            return fields;
        } catch (ConfigException e) {
            return null;
        }
    }

    /**
     * The Metadata transform: the fields, then the metadata, {@code metadata_fields { Table = src_table }}
     */
    private static List<Field> metadata(String plugin, Config config, List<Field> input) {
        if (!config.hasPath("metadata_fields")) {
            return input;
        }
        List<Field> fields = new ArrayList<>(input);
        try {
            for (Map.Entry<String, ConfigValue> entry : config.getObject("metadata_fields").entrySet()) {
                String key = entry.getKey().toLowerCase(Locale.ROOT);
                String type = STRING_METADATA.contains(key) ? "string" : null;
                fields.add(Field.computed(String.valueOf(entry.getValue().unwrapped()), type, false,
                        new FieldLineage.Step(plugin, "metadata", entry.getKey(), type)));
            }
            return fields;
        } catch (ConfigException e) {
            return null;
        }
    }

    /**
     * @return the fields a source produces with the source field each of them comes from, null when not known
     */
    private static List<Field> sourceFields(Plugin source, List<ObjectDescription> sourceTables) {
        List<Field> fields = readFields(source, sourceTables);
        return fields == null ? null : originate(fields, source.name(), "");
    }

    /**
     * Sets the source field of the fields read as they are from the source, the nested ones too.
     */
    private static List<Field> originate(List<Field> fields, String plugin, String prefix) {
        List<Field> result = new ArrayList<>();
        for (Field field : fields) {
            FieldLineage.SourceField origin = field.origin();
            if (origin != null && origin.plugin() == null) {
                origin = new FieldLineage.SourceField(plugin, origin.path(), origin.type());
            } else if (origin == null && field.steps().isEmpty()) {
                origin = new FieldLineage.SourceField(plugin, prefix + field.name(), field.type());
            }
            List<Field> children = field.children() == null ? null
                    : originate(field.children(), plugin, prefix + field.name() + ".");
            result.add(new Field(field.name(), field.type(), children, field.declared(), origin, field.steps()));
        }
        return result;
    }

    private static List<Field> readFields(Plugin source, List<ObjectDescription> sourceTables) {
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
        return table == null ? null : selectList(source.name(), query, columns(table));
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
        return table.fields().stream().map(field -> new Field(field.name(), databaseType(field.type()), null, false,
                new FieldLineage.SourceField(null, field.name(), field.type()), List.of()))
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
        return selectList("Sql", query, input);
    }

    /**
     * @param plugin the plugin running the query, for the steps of the fields
     */
    private static List<Field> selectList(String plugin, String query, List<Field> input) {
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
                fields.add(selected(plugin, name, alias.group(1).trim(), byName));
                continue;
            }
            if (!PATH.matcher(expression).matches()) {
                return null;
            }
            List<String> parts = parts(expression);
            fields.add(selected(plugin, parts.get(parts.size() - 1), expression, byName));
        }
        return fields;
    }

    /**
     * @return the field {@code <source> AS <name>} of a select list, with the source field it comes from
     */
    private static Field selected(String plugin, String name, String source, Map<String, Field> byName) {
        String expression = source.length() > MAX_EXPRESSION ? source.substring(0, MAX_EXPRESSION) + "..." : source;
        if (PATH.matcher(source).matches()) {
            Field field = resolve(source, byName);
            if (field == null) {
                return new Field(name, null);
            }
            // a nested field to a column is a rename as well
            boolean renamed = !name.equals(field.name()) || parts(source).size() > 1;
            return renamed ? field.then(name, field.type(), field.declared(),
                    new FieldLineage.Step(plugin, "rename", source, field.type())) : field.withName(name);
        }
        Matcher cast = CAST.matcher(source);
        String type = cast.matches() ? cast.group(2) : expressionType(source, byName);
        boolean declared = cast.matches();
        // the source field when the expression reads one field, e.g. PARSEDATETIME(FROM_UNIXTIME(ts / 1000, ...))
        List<Field> read = referenced(source, byName);
        if (read.size() == 1) {
            return read.get(0).then(name, type, declared, new FieldLineage.Step(plugin, "convert", expression, type));
        }
        return Field.computed(name, type, declared, new FieldLineage.Step(plugin, "expression", expression, type));
    }

    /**
     * @return the distinct fields an expression reads, the names of the functions and the strings left out
     */
    private static List<Field> referenced(String expression, Map<String, Field> byName) {
        String text = expression.replaceAll("'(?:[^']|'')*'", "''");
        List<Field> fields = new ArrayList<>();
        Matcher matcher = REFERENCE.matcher(text);
        while (matcher.find()) {
            Field field = resolve(matcher.group(1), byName);
            if (field != null && fields.stream().noneMatch(other -> other == field)) {
                fields.add(field);
            }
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

    private static List<Field> fieldMapper(String plugin, Config config, List<Field> input) {
        if (!config.hasPath("field_mapper")) {
            return null;
        }
        try {
            ConfigObject mapper = config.getObject("field_mapper");
            List<Field> fields = new ArrayList<>();
            for (Field field : input) {
                ConfigValue target = mapper.get(field.name());
                if (target != null && target.valueType() == ConfigValueType.STRING) {
                    String name = (String) target.unwrapped();
                    fields.add(name.equals(field.name()) ? field
                            : field.then(name, field.type(), field.declared(),
                                    new FieldLineage.Step(plugin, "rename", field.name(), field.type())));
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
