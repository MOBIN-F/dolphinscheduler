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

package org.apache.dolphinscheduler.ai.seatunnel.tuning;

import org.apache.dolphinscheduler.ai.connection.CdcSource;
import org.apache.dolphinscheduler.ai.connection.ConnectionSelection;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.ConnectionType.Role;
import org.apache.dolphinscheduler.ai.connection.ObjectDescription;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator;
import org.apache.dolphinscheduler.ai.seatunnel.validation.HoconValidator.PluginBlock;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueType;

/**
 * The tuning rules of the generated configs: the options which make a job reliable (upsert by the primary key of
 * the target table, the own consumer group of the task, the start of a Kafka source) and fast (batched inserts, the
 * parallelism after the partitions of the topic or the size of the table). A rule only applies when the config and
 * the selected connections tell enough, the result is the same for the same config.
 */
public final class SeatunnelTuner {

    static final long SMALL_TABLE = 1_000_000L;
    static final long LARGE_TABLE = 10_000_000L;
    static final int BATCH_SIZE = 5000;
    static final int DATABRICKS_BATCH_SIZE = 1000;
    /** The batches of a streaming job: the rows reach the table soon */
    static final int STREAMING_BATCH_SIZE = 100;
    static final int MAX_RETRIES = 3;
    static final int SPLIT_SIZE = 50_000;
    static final int FETCH_SIZE = 10_000;
    static final long CHECKPOINT_INTERVAL = 30_000L;
    /**
     * The least checkpoint timeout of a streaming job, the default of the cluster is 60 seconds
     */
    static final long CHECKPOINT_TIMEOUT = 300_000L;
    static final int CHECKPOINT_TIMEOUT_INTERVALS = 10;
    private static final Pattern PARAMETER = Pattern.compile("\\$\\{[^}]*}");
    private static final String TOKEN = "__ds_param__";

    private final int maxParallelism;

    private record Plugin(String section, String name, Config config) {

        String location() {
            return section + "." + name;
        }
    }

    public SeatunnelTuner(int maxParallelism) {
        this.maxParallelism = Math.max(1, maxParallelism);
    }

    /**
     * @return the options to change, empty when the config is already tuned or can not be parsed
     */
    public List<TuningItem> check(String configText, List<ConnectionSelection> selections) {
        List<TuningItem> items = new ArrayList<>();
        if (configText == null || configText.isBlank()) {
            return items;
        }
        Config env;
        List<Plugin> plugins = new ArrayList<>();
        try {
            // The task parameters may be unquoted, they are not resolved
            String text = PARAMETER.matcher(configText).replaceAll(TOKEN);
            Config whole = ConfigFactory.parseString(text);
            env = whole.hasPath("env") ? whole.getConfig("env") : ConfigFactory.empty();
            for (PluginBlock block : HoconValidator.extractBlocks(text)) {
                plugins.add(new Plugin(block.section(), block.name(), ConfigFactory.parseString(block.body())));
            }
        } catch (ConfigException e) {
            // The syntax errors are reported by the validation
            return items;
        }
        List<ConnectionSelection> connections = selections == null ? List.of() : selections;
        boolean streaming = "STREAMING".equalsIgnoreCase(string(env, "job.mode"));
        List<Plugin> sources = plugins.stream().filter(plugin -> plugin.section().equals("source"))
                .collect(Collectors.toList());
        for (Plugin plugin : plugins) {
            if (plugin.section().equals("sink") && plugin.name().equalsIgnoreCase("Jdbc")) {
                tuneJdbcSink(plugin, streaming, connections, items);
            }
            if (plugin.section().equals("source") && plugin.name().equalsIgnoreCase("Kafka")) {
                tuneKafkaSource(plugin, connections, items);
            }
            if (plugin.section().equals("source") && plugin.name().equalsIgnoreCase("Jdbc")) {
                tuneJdbcSource(plugin, items);
            }
            if (plugin.section().equals("source") && plugin.name().toLowerCase(Locale.ROOT).endsWith("-cdc")) {
                tuneCdcSource(plugin, env, streaming, connections, items);
            }
        }
        tuneKeys(plugins, connections, items);
        tuneSnapshotOnly(env, streaming, connections, items);
        tuneCdcSink(plugins, connections, items);
        tuneSchemaChanges(plugins, connections, items);
        if (streaming) {
            Long interval = number(env, "checkpoint.interval");
            if (interval == null || interval < 10_000L || interval > 60_000L) {
                items.add(new TuningItem("env", "checkpoint.interval", String.valueOf(CHECKPOINT_INTERVAL),
                        "a streaming job commits the offsets and flushes the sink at each checkpoint: 30 seconds "
                                + "balances the latency and the load",
                        interval == null));
            }
            tuneCheckpointTimeout(env, interval, items);
        }
        if (sources.size() == 1) {
            tuneParallelism(sources.get(0), env, connections, items);
        }
        return items;
    }

    private void tuneJdbcSink(Plugin sink, boolean streaming, List<ConnectionSelection> selections,
                              List<TuningItem> items) {
        Config config = sink.config();
        String url = string(config, "url");
        if (isUrl(url, "mysql") && !hasParam(url, "rewriteBatchedStatements")) {
            items.add(urlItem(sink, url, "rewriteBatchedStatements=true",
                    "without it MySQL runs the inserts of a batch one by one", true));
        }
        if (isUrl(url, "postgresql") && !hasParam(url, "reWriteBatchedInserts")) {
            items.add(urlItem(sink, url, "reWriteBatchedInserts=true",
                    "without it PostgreSQL runs the inserts of a batch one by one", true));
        }
        String table = string(config, "table");
        ConnectionSelection target = table == null || table.contains(TOKEN) || config.hasPath("query") ? null
                : selections.stream().filter(selection -> selection.role() == Role.SINK)
                        .filter(selection -> !selection.primaryKeys().isEmpty())
                        .filter(selection -> selection.descriptions().stream()
                                .anyMatch(description -> lastPart(description.object())
                                        .equalsIgnoreCase(lastPart(table))))
                        .findFirst().orElse(null);
        if (target != null) {
            List<String> keys = target.primaryKeys();
            List<String> configured = strings(config, "primary_keys");
            String expected = "[" + keys.stream().map(key -> "\"" + key + "\"").collect(Collectors.joining(", "))
                    + "]";
            if (!keys.equals(configured)) {
                items.add(new TuningItem(sink.location(), "primary_keys", expected,
                        "the primary key of the target table: the rows are updated by key, a job run again or "
                                + "restarted from a checkpoint does not fail on duplicate keys",
                        true));
            }
            if (config.hasPath("enable_upsert") && "false".equalsIgnoreCase(string(config, "enable_upsert"))) {
                items.add(new TuningItem(sink.location(), "enable_upsert", "true",
                        "the rows are updated by the primary key of the target table", true));
            }
        }
        if (!streaming) {
            int size = url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:databricks:")
                    ? DATABRICKS_BATCH_SIZE
                    : BATCH_SIZE;
            Long batch = number(config, "batch_size");
            if (batch == null || batch < size) {
                items.add(new TuningItem(sink.location(), "batch_size", String.valueOf(size),
                        "fewer round trips to the database for a batch job (the default is 1000)", false));
            }
        } else if (number(config, "batch_size") == null) {
            // the batch size written by the user is kept
            items.add(new TuningItem(sink.location(), "batch_size", String.valueOf(STREAMING_BATCH_SIZE),
                    "a streaming job writes small batches: the rows reach the table soon (the default is 1000)",
                    false));
        }
        // max_retries is an option of the sinks which are not exactly once
        boolean exactlyOnce = "true".equalsIgnoreCase(string(config, "is_exactly_once"));
        if (!exactlyOnce && number(config, "max_retries") == null) {
            items.add(new TuningItem(sink.location(), "max_retries", String.valueOf(MAX_RETRIES),
                    "a batch which fails, e.g. on a short outage of the database, is written again instead of "
                            + "failing the job",
                    true));
        }
    }

    /**
     * The key of the source rows chosen by the user: the primary key of a new target table, the key of the upsert
     * and of the Kafka partitions.
     */
    private void tuneKeys(List<Plugin> plugins, List<ConnectionSelection> selections, List<TuningItem> items) {
        List<String> keys = selections.stream().filter(item -> item.role() == Role.SOURCE)
                .flatMap(item -> item.keyFields().stream()).distinct().collect(Collectors.toList());
        if (keys.isEmpty()) {
            return;
        }
        String list = "[" + keys.stream().map(key -> "\"" + key + "\"").collect(Collectors.joining(", ")) + "]";
        boolean newTable = selections.stream().anyMatch(item -> item.role() == Role.SINK && item.newTable() != null
                && !item.newTable().isEmpty());
        List<Plugin> sources = plugins.stream().filter(plugin -> plugin.section().equals("source"))
                .collect(Collectors.toList());
        for (Plugin plugin : plugins) {
            String name = plugin.name().toLowerCase(Locale.ROOT);
            Config config = plugin.config();
            boolean messages = name.equals("kafka") || name.equals("http") || name.equals("websocket");
            boolean schema = config.hasPath("schema.fields") || config.hasPath("schema.columns");
            if (newTable && plugin.section().equals("source") && sources.size() == 1 && messages && schema) {
                if (!config.hasPath("schema.primaryKey")) {
                    items.add(new TuningItem(plugin.location(), "schema.primaryKey",
                            "{ name = \"pk\", columnNames = " + list + " }",
                            "the new target table is created with the primary key of the source", true));
                }
                List<String> unbounded = unboundedStringKeys(config, keys);
                if (!unbounded.isEmpty()) {
                    items.add(new TuningItem(plugin.location(), "schema.columns", "["
                            + unbounded.stream().map(key -> "{ name = \"" + key + "\", type = \"string\", "
                                    + "columnLength = 255, nullable = false }")
                                    .collect(Collectors.joining(", "))
                            + ", <the other fields as { name, type }>] instead of schema.fields",
                            "a string key without a length becomes a TEXT column, MySQL rejects it as a primary key",
                            true));
                }
            }
            if (newTable && plugin.section().equals("sink") && name.equals("jdbc")
                    && strings(config, "primary_keys").isEmpty()) {
                items.add(new TuningItem(plugin.location(), "primary_keys", list,
                        "the key of the source rows: they are updated by key, a job run again does not write them "
                                + "twice",
                        true));
            }
            if (plugin.section().equals("sink") && name.equals("kafka")
                    && strings(config, "partition_key_fields").isEmpty()) {
                items.add(new TuningItem(plugin.location(), "partition_key_fields", list,
                        "the messages of a key go to the same partition and keep their order", false));
            }
        }
    }

    /**
     * @return the string key fields without a length: in {@code schema.fields}, or a column without columnLength
     */
    private static List<String> unboundedStringKeys(Config config, List<String> keys) {
        List<String> unbounded = new ArrayList<>();
        if (config.hasPath("schema.columns")) {
            try {
                for (Config column : config.getConfigList("schema.columns")) {
                    String name = string(column, "name");
                    if (name != null && keys.contains(name) && "string".equalsIgnoreCase(string(column, "type"))
                            && !column.hasPath("columnLength")) {
                        unbounded.add(name);
                    }
                }
            } catch (ConfigException e) {
                // Reported by the validation
            }
            return unbounded;
        }
        for (String key : keys) {
            String type = string(config, "schema.fields.\"" + key + "\"");
            if (type != null && type.equalsIgnoreCase("string")) {
                unbounded.add(key);
            }
        }
        return unbounded;
    }

    /**
     * MySQL-CDC and Postgres-CDC: a streaming job with the start and the replication identity of the task.
     */
    private void tuneCdcSource(Plugin source, Config env, boolean streaming, List<ConnectionSelection> selections,
                               List<TuningItem> items) {
        Config config = source.config();
        boolean mysql = source.name().equalsIgnoreCase("MySQL-CDC");
        CdcSource cdc = selections.stream().filter(item -> item.role() == Role.SOURCE && item.capturesChanges())
                .map(ConnectionSelection::cdc).findFirst().orElse(null);
        if (!streaming) {
            items.add(new TuningItem("env", "job.mode", "\"STREAMING\"",
                    "the CDC source reads the changes continuously, a batch job never ends", true));
        }
        if (cdc != null && !cdc.startupMode().equalsIgnoreCase(string(config, "startup.mode"))) {
            items.add(new TuningItem(source.location(), "startup.mode", "\"" + cdc.startupMode() + "\"",
                    cdc.mode() == CdcSource.Mode.INITIAL ? "the existing rows first, then the changes, as selected"
                            : "the changes from now on, as selected",
                    true));
        }
        String stop = string(config, "stop.mode");
        if (stop != null && !stop.equalsIgnoreCase("never")) {
            items.add(new TuningItem(source.location(), "stop.mode", "\"never\"",
                    "a CDC job keeps reading the changes; stop.mode waits for a change which may never come", true));
        }
        if (mysql) {
            if (!config.hasPath("server-id")) {
                String range = cdc == null ? null : cdc.serverIdRange();
                items.add(new TuningItem(source.location(), "server-id",
                        range == null ? "\"<a unique range, e.g. 5400-5415>\"" : "\"" + range + "\"",
                        "each reader of the job is a MySQL replica with its own id: the jobs on the same server "
                                + "must not share them",
                        true));
            }
            String zone = cdc == null ? null : cdc.serverTimeZone();
            if (zone != null && !zone.isEmpty() && !config.hasPath("server-time-zone")) {
                items.add(new TuningItem(source.location(), "server-time-zone", "\"" + zone + "\"",
                        "the temporal values of the binlog are read in the time zone of the server, UTC by default",
                        true));
            }
        } else {
            if (!config.hasPath("slot.name")) {
                String slot = cdc == null ? null : cdc.slotName();
                items.add(new TuningItem(source.location(), "slot.name",
                        slot == null ? "\"<a unique slot name>\"" : "\"" + slot + "\"",
                        "the replication slot of the task: two jobs must not share a slot", true));
            }
            if (!config.hasPath("decoding.plugin.name")) {
                items.add(new TuningItem(source.location(), "decoding.plugin.name", "\"pgoutput\"",
                        "the logical decoding plugin built into PostgreSQL 10+", false));
            }
        }
    }

    /**
     * The DDL of the source applied to the sink (verified with SeaTunnel 2.3.13): MySQL-CDC straight into a Jdbc sink
     * of MySQL or PostgreSQL. A transform in between fails the job on the first DDL and the rows after it are lost.
     */
    private void tuneSchemaChanges(List<Plugin> plugins, List<ConnectionSelection> selections,
                                   List<TuningItem> items) {
        if (selections.stream().noneMatch(item -> item.role() == Role.SOURCE && item.schemaChanges())) {
            return;
        }
        for (Plugin plugin : plugins) {
            Config config = plugin.config();
            if (plugin.section().equals("source") && plugin.name().equalsIgnoreCase("MySQL-CDC")
                    && !"true".equalsIgnoreCase(string(config, "schema-changes.enabled"))) {
                items.add(new TuningItem(plugin.location(), "schema-changes.enabled", "true",
                        "the DDL of the source tables is applied to the sink tables, as selected", true));
            }
            if (plugin.section().equals("transform")) {
                items.add(new TuningItem(plugin.location(), "(the transform)", "removed, the source written "
                        + "straight to the sink",
                        "with the schema changes a transform fails the job on the first DDL and loses the rows after "
                                + "it",
                        true));
            }
            if (plugin.section().equals("sink")) {
                String url = string(config, "url");
                boolean jdbc = plugin.name().equalsIgnoreCase("Jdbc") && (isUrl(url, "mysql")
                        || isUrl(url, "postgresql"));
                if (!jdbc) {
                    items.add(new TuningItem(plugin.location(), "(the sink)", "a Jdbc sink of MySQL or PostgreSQL",
                            "the schema changes are applied by a Jdbc sink of MySQL or PostgreSQL; " + plugin.name()
                                    + " may not apply them",
                            false));
                }
            }
        }
    }

    /**
     * The existing rows only: a batch job reading with Jdbc, which ends after the copy.
     */
    private void tuneSnapshotOnly(Config env, boolean streaming, List<ConnectionSelection> selections,
                                  List<TuningItem> items) {
        boolean snapshot = selections.stream().anyMatch(item -> item.role() == Role.SOURCE && item.cdc() != null
                && !item.capturesChanges());
        if (snapshot && streaming) {
            items.add(new TuningItem("env", "job.mode", "\"BATCH\"",
                    "a full copy of the existing rows ends after the copy", true));
        }
    }

    /**
     * The changes read by CDC are applied by key: the updates and the deletes need the primary keys of the sink.
     */
    private void tuneCdcSink(List<Plugin> plugins, List<ConnectionSelection> selections, List<TuningItem> items) {
        List<String> keys = selections.stream().filter(item -> item.role() == Role.SOURCE && item.capturesChanges())
                .flatMap(item -> item.keyFields().stream()).distinct().collect(Collectors.toList());
        boolean cdc = selections.stream().anyMatch(item -> item.role() == Role.SOURCE && item.capturesChanges());
        boolean existingKey = selections.stream().anyMatch(item -> item.role() == Role.SINK
                && !item.primaryKeys().isEmpty());
        if (!cdc || keys.isEmpty() || existingKey) {
            return;
        }
        String list = "[" + keys.stream().map(key -> "\"" + key + "\"").collect(Collectors.joining(", ")) + "]";
        for (Plugin plugin : plugins) {
            if (plugin.section().equals("sink") && plugin.name().equalsIgnoreCase("Jdbc")
                    && strings(plugin.config(), "primary_keys").isEmpty()
                    && items.stream().noneMatch(item -> item.location().equals(plugin.location())
                            && item.option().equals("primary_keys"))) {
                items.add(new TuningItem(plugin.location(), "primary_keys", list,
                        "the updates and the deletes captured by CDC are applied by key", true));
            }
        }
    }

    private void tuneJdbcSource(Plugin source, List<TuningItem> items) {
        Config config = source.config();
        String url = string(config, "url");
        if (url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:databricks:")) {
            tuneDatabricksSource(source, items);
            return;
        }
        boolean mysql = isUrl(url, "mysql");
        if (!mysql && !isUrl(url, "postgresql")) {
            return;
        }
        // An explicit value of the user (e.g. useCursorFetch=false) is kept
        List<String> params = new ArrayList<>();
        List<String> reasons = new ArrayList<>();
        boolean cursor = mysql && !hasParam(url, "useCursorFetch");
        if (cursor) {
            params.add("useCursorFetch=true");
            reasons.add("without a server cursor MySQL loads the whole split in memory, fetch_size has no effect");
        }
        if (mysql && !hasParam(url, "zeroDateTimeBehavior")) {
            params.add("zeroDateTimeBehavior=convertToNull");
            reasons.add("the zero dates such as 0000-00-00 are read as NULL instead of failing the job");
        }
        if (!params.isEmpty()) {
            items.add(urlItem(source, url, String.join("&", params), String.join("; ", reasons), cursor));
        }
        Long fetch = number(config, "fetch_size");
        if (fetch == null || fetch <= 0) {
            items.add(new TuningItem(source.location(), "fetch_size", String.valueOf(FETCH_SIZE),
                    "the rows are read by chunks instead of all at once", false));
        }
    }

    /**
     * A checkpoint which does not complete within the timeout fails the whole job, e.g. when the sink is slow for a
     * while: the default of the cluster (60 seconds) is too short for a job running for days.
     */
    private void tuneCheckpointTimeout(Config env, Long interval, List<TuningItem> items) {
        long effective = interval == null || interval < 10_000L || interval > 60_000L ? CHECKPOINT_INTERVAL : interval;
        long expected = Math.max(CHECKPOINT_TIMEOUT, CHECKPOINT_TIMEOUT_INTERVALS * effective);
        Long timeout = number(env, "checkpoint.timeout");
        if (timeout == null) {
            items.add(new TuningItem("env", "checkpoint.timeout", String.valueOf(expected),
                    "a checkpoint not completed within the timeout fails the whole job: the default of the cluster "
                            + "(60 seconds) is exceeded as soon as the sink is slow for a while (locks, a vacuum, the "
                            + "network); " + expected / 60_000 + " minutes leave a margin and still fail a stuck job",
                    true));
        } else if (timeout < 2 * effective || timeout < 120_000L) {
            items.add(new TuningItem("env", "checkpoint.timeout", String.valueOf(expected),
                    "the checkpoint timeout is short for the interval: a slow sink fails the whole job", false));
        }
    }

    /**
     * Databricks is read with the generic JDBC dialect of SeaTunnel 2.3.13, which drops the schema of a table_path:
     * catalog.schema.table is read as catalog.table and the table is not found. A query is sent as it is.
     */
    private void tuneDatabricksSource(Plugin source, List<TuningItem> items) {
        String tablePath = string(source.config(), "table_path");
        if (tablePath == null || tablePath.isBlank()) {
            return;
        }
        String reason = "the generic JDBC dialect of SeaTunnel drops the schema of a table_path ("
                + tablePath + " is read without its schema and the table is not found), a query is sent to "
                + "Databricks as it is";
        items.add(new TuningItem(source.location(), "table_path", "removed, replaced by query", reason, true));
        if (!source.config().hasPath("query")) {
            items.add(new TuningItem(source.location(), "query", "\"SELECT * FROM " + tablePath.trim() + "\"",
                    reason + "; the three-part name catalog.schema.table", true));
        }
    }

    private static boolean isUrl(String url, String database) {
        return url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:" + database + ":");
    }

    private static boolean hasParam(String url, String key) {
        int query = url.indexOf('?');
        if (query < 0) {
            return false;
        }
        for (String pair : url.substring(query + 1).split("&")) {
            if (pair.split("=", 2)[0].trim().equalsIgnoreCase(key)) {
                return true;
            }
        }
        return false;
    }

    private static TuningItem urlItem(Plugin plugin, String url, String param, String reason, boolean required) {
        return new TuningItem(plugin.location(), "url", "\"" + url + (url.contains("?") ? "&" : "?") + param + "\"",
                reason, required);
    }

    private void tuneKafkaSource(Plugin source, List<ConnectionSelection> selections, List<TuningItem> items) {
        Config config = source.config();
        String servers = string(config, "bootstrap.servers");
        ConnectionSelection selection = selections.stream()
                .filter(item -> item.role() == Role.SOURCE && item.connection().type() == ConnectionType.KAFKA)
                .filter(item -> item.connection().param("bootstrap_servers").equals(servers))
                .findFirst().orElse(null);
        if (selection != null && selection.consumerGroup() != null && !selection.consumerGroup().isEmpty()
                && !selection.consumerGroup().equals(string(config, "consumer.group"))) {
            items.add(new TuningItem(source.location(), "consumer.group", "\"" + selection.consumerGroup() + "\"",
                    "the own group of the task: the default group is shared by all the jobs, which take the "
                            + "partitions and the offsets of each other",
                    true));
        }
        String startMode = string(config, "start_mode");
        if (startMode == null) {
            items.add(new TuningItem(source.location(), "start_mode", "\"group_offsets\"",
                    "the job continues from the committed offsets of its group after a restart", true));
        }
        if ((startMode == null || startMode.equalsIgnoreCase("group_offsets"))
                && kafkaConfig(config, "auto.offset.reset") == null) {
            items.add(new TuningItem(source.location(), "kafka.config.auto.offset.reset", "\"none\"",
                    "expired offsets fail the job instead of skipping the messages to the latest ones", true));
        }
    }

    private void tuneParallelism(Plugin source, Config env, List<ConnectionSelection> selections,
                                 List<TuningItem> items) {
        Integer expected = null;
        String reason = null;
        String name = source.name().toLowerCase(Locale.ROOT);
        Config config = source.config();
        if (name.equals("kafka")) {
            Long partitions = selections.stream()
                    .filter(item -> item.role() == Role.SOURCE && item.connection().type() == ConnectionType.KAFKA)
                    .flatMap(item -> item.descriptions().stream()).map(ObjectDescription::partitions)
                    .filter(count -> count != null && count > 0).reduce(Long::sum).orElse(null);
            if (partitions != null) {
                expected = (int) Math.min(partitions, maxParallelism);
                reason = "one reader per partition of the topics (" + partitions + " partitions, at most "
                        + maxParallelism + ")";
            }
        } else if (name.endsWith("-cdc")) {
            List<String> tables = strings(config, "table-names");
            Long rows = selections.stream().filter(item -> item.role() == Role.SOURCE)
                    .flatMap(item -> item.descriptions().stream()).map(ObjectDescription::rowCount)
                    .filter(count -> count != null).reduce(Long::sum).orElse(null);
            if (rows != null && !tables.isEmpty()) {
                int limit = Math.min(maxParallelism, CdcSource.SERVER_ID_RANGE);
                expected = rows < SMALL_TABLE ? 1 : rows < LARGE_TABLE ? Math.min(4, limit) : limit;
                reason = "about " + String.format("%,d", rows) + " rows to read in the snapshot: "
                        + (expected == 1 ? "one reader is enough" : expected + " readers");
                Long split = number(config, "snapshot.split.size");
                if (rows >= SMALL_TABLE && (split == null || split < SPLIT_SIZE)) {
                    items.add(new TuningItem(source.location(), "snapshot.split.size", String.valueOf(SPLIT_SIZE),
                            "larger snapshot splits, fewer queries (the default is 8096 rows)", false));
                }
            }
        } else if (name.equals("jdbc") && config.hasPath("table_path")) {
            String tablePath = string(config, "table_path");
            Long rows = selections.stream().filter(item -> item.role() == Role.SOURCE)
                    .flatMap(item -> item.descriptions().stream())
                    .filter(description -> tablePath != null
                            && lastPart(description.object()).equalsIgnoreCase(lastPart(tablePath)))
                    .map(ObjectDescription::rowCount).filter(count -> count != null).findFirst().orElse(null);
            if (rows != null) {
                expected = rows < SMALL_TABLE ? 1 : rows < LARGE_TABLE ? Math.min(4, maxParallelism) : maxParallelism;
                reason = "about " + String.format("%,d", rows) + " rows: " + (expected == 1
                        ? "one reader is enough"
                        : "the table is read in splits by " + expected + " readers");
                Long split = number(config, "split.size");
                if (rows >= SMALL_TABLE && (split == null || split < SPLIT_SIZE)) {
                    items.add(new TuningItem(source.location(), "split.size", String.valueOf(SPLIT_SIZE),
                            "larger splits of the table, fewer queries (the default is 8096 rows)", false));
                }
            }
        } else if (name.equals("http") || name.equals("websocket")) {
            expected = 1;
            reason = "the source has a single reader, a higher parallelism only starts idle readers";
        }
        if (expected == null) {
            return;
        }
        Long current = number(config, "parallelism");
        String location = current != null ? source.location() : "env";
        if (current == null) {
            current = number(env, "parallelism");
        }
        if (current == null) {
            current = number(env, "execution.parallelism");
        }
        long effective = current == null ? 1 : current;
        if (effective != expected) {
            items.add(new TuningItem(location, "parallelism", String.valueOf(expected), reason, false));
        }
    }

    /**
     * @return the items for the LLM, one per line
     */
    public static String describe(List<TuningItem> items) {
        return items.stream().map(item -> "- " + item + (item.required() ? " [required]" : ""))
                .collect(Collectors.joining("\n"));
    }

    /**
     * @return a Kafka property, written {@code auto.offset.reset = latest} (nested) or quoted as one key
     */
    private static String kafkaConfig(Config config, String key) {
        String nested = string(config, "kafka.config." + key);
        return nested != null ? nested : string(config, "kafka.config.\"" + key + "\"");
    }

    private static String string(Config config, String path) {
        try {
            return config.hasPath(path) ? config.getString(path) : null;
        } catch (ConfigException e) {
            return null;
        }
    }

    private static Long number(Config config, String path) {
        try {
            return config.hasPath(path) ? config.getLong(path) : null;
        } catch (ConfigException e) {
            return null;
        }
    }

    private static List<String> strings(Config config, String path) {
        try {
            if (!config.hasPath(path)) {
                return List.of();
            }
            if (config.getValue(path).valueType() == ConfigValueType.LIST) {
                return config.getStringList(path);
            }
            return List.of(config.getString(path).split("\\s*,\\s*"));
        } catch (ConfigException e) {
            return List.of();
        }
    }

    private static String lastPart(String path) {
        String value = path.replaceAll("[`\"]", "");
        int dot = value.lastIndexOf('.');
        return dot >= 0 ? value.substring(dot + 1) : value;
    }
}
