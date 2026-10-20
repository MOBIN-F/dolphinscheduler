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
    static final int SPLIT_SIZE = 50_000;
    static final int FETCH_SIZE = 10_000;
    static final long CHECKPOINT_INTERVAL = 30_000L;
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
        }
        if (streaming) {
            Long interval = number(env, "checkpoint.interval");
            if (interval == null || interval < 10_000L || interval > 60_000L) {
                items.add(new TuningItem("env", "checkpoint.interval", String.valueOf(CHECKPOINT_INTERVAL),
                        "a streaming job commits the offsets and flushes the sink at each checkpoint: 30 seconds "
                                + "balances the latency and the load",
                        interval == null));
            }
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
        }
    }

    private void tuneJdbcSource(Plugin source, List<TuningItem> items) {
        Config config = source.config();
        String url = string(config, "url");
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
            items.add(new TuningItem(source.location(), "kafka.config.auto.offset.reset", "\"latest\"",
                    "the first run of a new group starts from the latest messages instead of the whole topic", true));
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
