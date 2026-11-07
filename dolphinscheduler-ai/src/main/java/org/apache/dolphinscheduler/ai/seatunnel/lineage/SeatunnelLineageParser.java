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

package org.apache.dolphinscheduler.ai.seatunnel.lineage;

import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator.PluginBlock;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;

/**
 * Reads the objects a SeaTunnel job reads and writes from its config, without connecting to the data sources: the
 * regular expressions are kept to be expanded by the caller.
 */
public final class SeatunnelLineageParser {

    private static final Pattern PARAMETER = Pattern.compile("\\$\\{[^}]*}");
    private static final Pattern TOKEN = Pattern.compile("__ds_lineage_(\\d+)__");
    private static final Set<String> OUTPUT_KEYS = Set.of("plugin_output", "result_table_name");
    private static final Set<String> INPUT_KEYS = Set.of("plugin_input", "source_table_name");
    /**
     * The tables of a SQL query, not the ones of a sub query
     */
    private static final Pattern SQL_TABLE = Pattern.compile(
            "(?i)\\b(?:from|join)\\s+((?:[`\"\\[]?[\\w$]+[`\"\\]]?\\s*\\.\\s*){0,2}[`\"\\[]?[\\w$]+[`\"\\]]?)");
    private static final Pattern INSERT_TABLE = Pattern.compile(
            "(?i)\\binsert\\s+(?:into\\s+)?((?:[`\"\\[]?[\\w$]+[`\"\\]]?\\s*\\.\\s*){0,2}[`\"\\[]?[\\w$]+[`\"\\]]?)");
    private static final int MAX_OBJECT_LENGTH = 300;
    private static final Set<String> NOT_DATA_SOURCES = Set.of("console", "fakesource", "assert");

    private SeatunnelLineageParser() {
    }

    public static ParsedJob parse(String configText) {
        if (configText == null || configText.isBlank()) {
            return ParsedJob.failed("the config is empty");
        }
        List<String> parameters = new ArrayList<>();
        String text = tokenize(configText, parameters);
        try {
            ConfigFactory.parseString(text);
        } catch (ConfigException e) {
            return ParsedJob.failed("HOCON syntax error: " + e.getMessage());
        }
        List<PluginEnd> sources = new ArrayList<>();
        List<TableTransform> transforms = new ArrayList<>();
        List<PluginEnd> sinks = new ArrayList<>();
        for (PluginBlock block : HoconValidator.extractBlocks(text)) {
            Config config;
            try {
                config = ConfigFactory.parseString(block.body());
            } catch (ConfigException e) {
                return ParsedJob.failed("HOCON syntax error in " + block.location() + ": " + e.getMessage());
            }
            Block plugin = new Block(block.name(), config, parameters);
            switch (block.section()) {
                case "source":
                    sources.add(source(plugin));
                    break;
                case "transform":
                    transforms.add(new TableTransform(block.name(), plugin.labels(INPUT_KEYS),
                            plugin.labels(OUTPUT_KEYS), config));
                    break;
                case "sink":
                    sinks.add(sink(plugin));
                    break;
                default:
                    break;
            }
        }
        if (sources.isEmpty() && sinks.isEmpty()) {
            return ParsedJob.failed("no source or sink in the config");
        }
        return new ParsedJob(sources, transforms, sinks, null);
    }

    private static PluginEnd source(Block block) {
        String name = block.name.toLowerCase(Locale.ROOT);
        if (name.equals("kafka")) {
            return kafkaSource(block);
        }
        if (name.equals("jdbc")) {
            return jdbcSource(block);
        }
        if (name.endsWith("-cdc")) {
            return cdcSource(block);
        }
        if (name.equals("clickhouse")) {
            String database = block.string("database");
            List<DeclaredObject> objects = new ArrayList<>();
            String tablePath = block.string("table_path");
            if (tablePath != null) {
                objects.add(table("table_path", tablePath, false, database));
            } else if (block.string("sql") != null) {
                objects.addAll(sql("sql", block.string("sql"), false, database));
            }
            return end(block, "source", Addresses.CLICKHOUSE,
                    Addresses.normalize(block.string("host"), Addresses.CLICKHOUSE), database, objects, null);
        }
        if (name.equals("http")) {
            String url = block.string("url");
            List<DeclaredObject> objects = new ArrayList<>();
            if (url != null) {
                objects.add(url.contains("${") ? DeclaredObject.param(rule("url", url), new TableId(null, null, url))
                        : DeclaredObject.literal(rule("url", url), new TableId(null, null, path(url))));
            }
            return end(block, "source", Addresses.HTTP, url == null ? "" : Addresses.ofHttpUrl(url), null, objects,
                    null);
        }
        if (name.equals("websocket")) {
            return webSocketSource(block);
        }
        return otherEnd(block, "source");
    }

    /**
     * The subscription messages are the objects, the authentication messages (with a secret reference) are not.
     */
    private static PluginEnd webSocketSource(Block block) {
        String url = block.string("url");
        List<DeclaredObject> objects = new ArrayList<>();
        for (String message : block.messages("open_messages")) {
            if (message.contains("${stconn.")) {
                continue;
            }
            String rule = rule("open_messages", message);
            String object = message.length() > MAX_OBJECT_LENGTH ? message.substring(0, MAX_OBJECT_LENGTH) + "..."
                    : message;
            objects.add(message.contains("${") ? DeclaredObject.param(rule, new TableId(null, null, object))
                    : new DeclaredObject(LineageMode.LITERAL, rule, new TableId(null, null, object), null, null,
                            false));
        }
        if (objects.isEmpty() && url != null) {
            objects.add(url.contains("${") ? DeclaredObject.param(rule("url", url), new TableId(null, null, url))
                    : new DeclaredObject(LineageMode.LITERAL, rule("url", url), new TableId(null, null, path(url)),
                            null, null, false));
        }
        if (objects.isEmpty()) {
            objects.add(DeclaredObject.unknown("url"));
        }
        return end(block, "source", Addresses.WEBSOCKET, url == null ? "" : Addresses.ofHttpUrl(url), null, objects,
                null);
    }

    private static PluginEnd kafkaSource(Block block) {
        List<DeclaredObject> objects = new ArrayList<>();
        // the topics of a multi-table source: tables_configs and table_list are both options of the Kafka source
        List<Config> tables = new ArrayList<>(block.configList("tables_configs"));
        tables.addAll(block.configList("table_list"));
        if (!tables.isEmpty()) {
            for (Config table : tables) {
                Block entry = new Block(block.name, table, block.parameters);
                objects.addAll(topics(entry.string("topic"), entry.bool("pattern")));
            }
        } else {
            objects.addAll(topics(block.string("topic"), block.bool("pattern")));
        }
        return end(block, "source", Addresses.KAFKA, Addresses.normalize(block.string("bootstrap.servers"), null),
                null, objects, null);
    }

    private static List<DeclaredObject> topics(String topic, boolean pattern) {
        if (topic == null || topic.isBlank()) {
            return List.of(DeclaredObject.unknown("topic"));
        }
        String rule = rule("topic", topic) + (pattern ? ", pattern = true" : "");
        if (topic.contains("${")) {
            return List.of(DeclaredObject.param(rule, new TableId(null, null, topic)));
        }
        if (pattern) {
            return List.of(DeclaredObject.regex(rule, topic, null));
        }
        List<DeclaredObject> objects = new ArrayList<>();
        for (String name : topic.split(",")) {
            if (!name.isBlank()) {
                objects.add(DeclaredObject.literal(rule, new TableId(null, null, name.trim())));
            }
        }
        return objects;
    }

    private static PluginEnd jdbcSource(Block block) {
        Addresses.JdbcUrl url = Addresses.parseJdbcUrl(block.string("url"));
        boolean withSchema = withSchema(url.category());
        boolean useRegex = block.bool("use_regex");
        List<DeclaredObject> objects = new ArrayList<>();
        List<Config> tables = block.configList("table_list");
        List<Block> entries = tables.isEmpty() ? List.of(block)
                : tables.stream().map(table -> new Block(block.name, table, block.parameters))
                        .collect(Collectors.toList());
        for (Block entry : entries) {
            String tablePath = entry.string("table_path");
            String query = entry.string("query");
            if (tablePath != null && !tablePath.isBlank()) {
                if (useRegex && !tablePath.contains("${")) {
                    objects.add(DeclaredObject.regex(rule("table_path", tablePath) + ", use_regex = true",
                            tablePath, null));
                } else {
                    objects.add(table("table_path", tablePath, withSchema, url.database()));
                }
            } else if (query != null && !query.isBlank()) {
                objects.addAll(sql("query", query, withSchema, url.database()));
            } else {
                objects.add(DeclaredObject.unknown("table_path"));
            }
        }
        return end(block, "source", url.category(), url.address(), url.database(), objects, null);
    }

    /**
     * MySQL-CDC, Postgres-CDC...: table-names, database-names, table-pattern and database-pattern.
     */
    private static PluginEnd cdcSource(Block block) {
        String url = block.string("base-url");
        Addresses.JdbcUrl jdbcUrl = Addresses.parseJdbcUrl(url);
        String category = jdbcUrl.category();
        if (PluginEnd.OTHER.equals(category)) {
            category = Addresses.category(block.name.substring(0, block.name.length() - "-cdc".length())
                    .replace("Postgres", "postgresql"));
        }
        boolean withSchema = withSchema(category);
        List<String> tableNames = block.strings("table-names");
        List<String> databaseNames = block.strings("database-names");
        String tablePattern = block.string("table-pattern");
        String databasePattern = block.string("database-pattern");
        List<DeclaredObject> objects = new ArrayList<>();
        if (!tableNames.isEmpty()) {
            for (String tableName : tableNames) {
                objects.add(table("table-names", tableName, withSchema, jdbcUrl.database()));
            }
        } else if (tablePattern != null && !tablePattern.isBlank()) {
            String databases = databasePattern != null ? databasePattern
                    : databaseNames.isEmpty() ? null
                            : databaseNames.stream().map(Pattern::quote).collect(Collectors.joining("|"));
            objects.add(DeclaredObject.regex(rule("table-pattern", tablePattern), tablePattern, databases));
        } else if (databasePattern != null && !databasePattern.isBlank()) {
            objects.add(DeclaredObject.regex(rule("database-pattern", databasePattern),
                    "(?:" + databasePattern + ")\\..+", databasePattern));
        } else if (!databaseNames.isEmpty()) {
            for (String database : databaseNames) {
                objects.add(DeclaredObject.regex(rule("database-names", database), Pattern.quote(database) + "\\..+",
                        Pattern.quote(database)));
            }
        } else {
            objects.add(DeclaredObject.unknown("table-names"));
        }
        return end(block, "source", category, jdbcUrl.address(), jdbcUrl.database(), objects, null);
    }

    private static PluginEnd sink(Block block) {
        String name = block.name.toLowerCase(Locale.ROOT);
        switch (name) {
            case "jdbc": {
                Addresses.JdbcUrl url = Addresses.parseJdbcUrl(block.string("url"));
                String database = firstNonBlank(block.string("database"), url.database());
                String table = block.string("table");
                String rule = table != null ? rule("table", table) : null;
                if (table == null && block.string("query") != null) {
                    Matcher matcher = INSERT_TABLE.matcher(block.string("query"));
                    table = matcher.find() ? unquote(matcher.group(1)) : null;
                    rule = rule("query", block.string("query"));
                }
                if (table == null) {
                    table = "${table_name}";
                    rule = "table = ${table_name} (default)";
                }
                return end(block, "sink", url.category(), url.address(), database, List.of(),
                        new SinkTarget(database, table, rule));
            }
            case "clickhouse": {
                String database = block.string("database");
                String table = firstNonBlank(block.string("table"), "${table_name}");
                return end(block, "sink", Addresses.CLICKHOUSE,
                        Addresses.normalize(block.string("host"), Addresses.CLICKHOUSE), database, List.of(),
                        new SinkTarget(database, table, rule("table", table)));
            }
            case "kafka": {
                String topic = firstNonBlank(block.string("topic"), "${table_name}");
                return end(block, "sink", Addresses.KAFKA, Addresses.normalize(block.string("bootstrap.servers"),
                        null), null, List.of(), new SinkTarget(null, topic, rule("topic", topic)));
            }
            case "s3file": {
                String bucket = block.string("bucket");
                String path = block.string("path");
                return end(block, "sink", Addresses.S3, bucket == null ? "" : bucket.replaceFirst("(?i)^s3a?://", ""),
                        null, List.of(), new SinkTarget(null, path, rule("path", path)));
            }
            default: {
                PluginEnd other = otherEnd(block, "sink");
                String database = block.string("database");
                String table = block.string("table");
                return new PluginEnd(other.section(), other.plugin(), other.category(), other.address(), database,
                        other.options(), other.inputs(), other.outputs(), List.of(),
                        table == null ? new SinkTarget(null, null, block.name)
                                : new SinkTarget(database, table, rule("table", table)));
            }
        }
    }

    /**
     * A plugin without specific support: the address from the usual options, the object is the plugin itself.
     */
    private static PluginEnd otherEnd(Block block, String section) {
        String category = NOT_DATA_SOURCES.contains(block.name.toLowerCase(Locale.ROOT)) ? PluginEnd.OTHER
                : block.name.replaceAll("[^A-Za-z0-9]", "").toUpperCase(Locale.ROOT);
        String address = "";
        String url = firstNonBlank(block.string("url"), block.string("base-url"));
        if (url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:")) {
            Addresses.JdbcUrl jdbcUrl = Addresses.parseJdbcUrl(url);
            category = jdbcUrl.category();
            address = jdbcUrl.address();
        } else if (url != null) {
            address = Addresses.ofHttpUrl(url);
        } else {
            for (String key : List.of("hosts", "host", "fenodes", "nodeUrls", "bootstrap.servers", "endpoint")) {
                String hosts = block.string(key);
                if (hosts != null) {
                    address = Addresses.normalize(hosts.replaceAll("[\\[\\]\"]", ""), null);
                    break;
                }
            }
        }
        List<DeclaredObject> objects = "source".equals(section) ? List.of(DeclaredObject.unknown(block.name))
                : List.of();
        return end(block, section, category, address, null, objects, null);
    }

    private static PluginEnd end(Block block, String section, String category, String address, String database,
                                 List<DeclaredObject> objects, SinkTarget target) {
        return new PluginEnd(section, block.name, category, address, database, block.options(),
                block.labels(INPUT_KEYS), block.labels(OUTPUT_KEYS), objects, target);
    }

    private static DeclaredObject table(String key, String path, boolean withSchema, String database) {
        String rule = rule(key, path);
        TableId table = TableId.parse(path, withSchema, database);
        return path.contains("${") ? DeclaredObject.param(rule, table) : DeclaredObject.literal(rule, table);
    }

    private static List<DeclaredObject> sql(String key, String query, boolean withSchema, String database) {
        String rule = rule(key, query);
        if (query.contains("${")) {
            return List.of(DeclaredObject.param(rule, new TableId(database, null, query)));
        }
        Set<String> names = new LinkedHashSet<>();
        Matcher matcher = SQL_TABLE.matcher(stripSql(query));
        while (matcher.find()) {
            names.add(unquote(matcher.group(1)));
        }
        if (names.isEmpty()) {
            return List.of(DeclaredObject.unknown(rule));
        }
        // SeaTunnel names the rows of a query with its single table only
        boolean routable = names.size() == 1;
        return names.stream().map(name -> DeclaredObject.sql(rule, TableId.parse(name, withSchema, database),
                routable)).collect(Collectors.toList());
    }

    /**
     * The comments and the string literals are removed, so that a table name in them is not read.
     */
    private static String stripSql(String query) {
        return query.replaceAll("(?s)/\\*.*?\\*/", " ").replaceAll("--[^\\n]*", " ").replaceAll("'(?:[^']|'')*'",
                "''");
    }

    private static String unquote(String name) {
        return name.replaceAll("[`\"\\[\\]\\s]", "");
    }

    private static boolean withSchema(String category) {
        return Addresses.POSTGRESQL.equals(category) || "SQLSERVER".equals(category);
    }

    private static String rule(String key, String value) {
        String text = value == null ? "" : value.replaceAll("\\s+", " ").trim();
        return key + " = " + (text.length() > 300 ? text.substring(0, 300) + "..." : text);
    }

    private static String path(String url) {
        try {
            String path = java.net.URI.create(url.trim()).getRawPath();
            return path == null || path.isEmpty() ? "/" : path;
        } catch (RuntimeException e) {
            return url;
        }
    }

    private static String firstNonBlank(String first, String second) {
        return first != null && !first.isBlank() ? first : second;
    }

    /**
     * The task parameters such as {@code ${bizdate}} and {@code ${stconn.key.field}} are replaced by tokens, so that
     * the HOCON parser does not resolve them, and restored in the values.
     */
    private static String tokenize(String text, List<String> parameters) {
        Matcher matcher = PARAMETER.matcher(text);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            parameters.add(matcher.group());
            matcher.appendReplacement(result, "__ds_lineage_" + (parameters.size() - 1) + "__");
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private static final class Block {

        private final String name;
        private final Config config;
        private final List<String> parameters;

        Block(String name, Config config, List<String> parameters) {
            this.name = name;
            this.config = config;
            this.parameters = parameters;
        }

        String string(String path) {
            try {
                if (!config.hasPath(path)) {
                    return null;
                }
                ConfigValue value = config.getValue(path);
                if (value.valueType() == ConfigValueType.LIST || value.valueType() == ConfigValueType.OBJECT) {
                    return null;
                }
                return restore(String.valueOf(value.unwrapped()));
            } catch (ConfigException e) {
                return null;
            }
        }

        boolean bool(String path) {
            return "true".equalsIgnoreCase(string(path));
        }

        /**
         * A list, or a string of values separated by commas.
         */
        List<String> strings(String path) {
            List<String> result = new ArrayList<>();
            try {
                if (!config.hasPath(path)) {
                    return result;
                }
                ConfigValue value = config.getValue(path);
                if (value.valueType() == ConfigValueType.LIST) {
                    for (Object item : (List<?>) value.unwrapped()) {
                        result.add(restore(String.valueOf(item)).trim());
                    }
                } else if (value.valueType() != ConfigValueType.OBJECT) {
                    for (String item : restore(String.valueOf(value.unwrapped())).split(",")) {
                        result.add(item.trim());
                    }
                }
            } catch (ConfigException e) {
                // Not readable
            }
            result.removeIf(String::isEmpty);
            return result;
        }

        /**
         * A list of messages, or a single message: unlike {@link #strings}, a string is not split by commas.
         */
        List<String> messages(String path) {
            try {
                if (config.hasPath(path) && config.getValue(path).valueType() != ConfigValueType.LIST) {
                    String value = string(path);
                    return value == null || value.isBlank() ? List.of() : List.of(value.trim());
                }
            } catch (ConfigException e) {
                return List.of();
            }
            return strings(path);
        }

        List<Config> configList(String path) {
            try {
                if (config.hasPath(path) && config.getValue(path).valueType() == ConfigValueType.LIST) {
                    return new ArrayList<>(config.getConfigList(path));
                }
            } catch (ConfigException e) {
                // Not a list of objects
            }
            return List.of();
        }

        List<String> labels(Set<String> keys) {
            List<String> labels = new ArrayList<>();
            for (String key : keys) {
                labels.addAll(strings(key));
            }
            return labels;
        }

        /**
         * The scalar options, flattened, e.g. {@code kafka.config.sasl.mechanism}.
         */
        Map<String, String> options() {
            Map<String, String> options = new LinkedHashMap<>();
            for (Map.Entry<String, ConfigValue> entry : config.entrySet()) {
                if (entry.getValue().valueType() != ConfigValueType.LIST
                        && entry.getValue().valueType() != ConfigValueType.OBJECT) {
                    options.put(entry.getKey().replace("\"", ""),
                            restore(String.valueOf(entry.getValue().unwrapped())));
                }
            }
            return options;
        }

        private String restore(String value) {
            Matcher matcher = TOKEN.matcher(value);
            StringBuilder result = new StringBuilder();
            while (matcher.find()) {
                int index = Integer.parseInt(matcher.group(1));
                String parameter = index < parameters.size() ? parameters.get(index) : matcher.group();
                matcher.appendReplacement(result, Matcher.quoteReplacement(parameter));
            }
            matcher.appendTail(result);
            return result.toString();
        }
    }
}
