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

package org.apache.dolphinscheduler.api.service.seatunnel;

import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerLag;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.DeclaredObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.LineageMode;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.ParsedJob;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelLineageParser;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * A Kafka source of a SeaTunnel task: its consumer group, its topics and its cluster, read from the config of the
 * task. Shared by the lag of the groups and the start position of the groups.
 */
final class SeatunnelKafkaSource {

    /**
     * The group of a Kafka source of SeaTunnel without consumer.group
     */
    static final String DEFAULT_GROUP = "SeaTunnel-Consumer-Group";

    /**
     * The start of a Kafka source of SeaTunnel without start_mode
     */
    static final String DEFAULT_START_MODE = "group_offsets";

    final TaskDefinition task;
    final PluginEnd end;
    String group;
    /** start_mode in lower case */
    String startMode;
    KafkaConsumerLag.Topics topics;
    String topicsText;
    String address;
    String connKey;
    SeatunnelConnection connection;
    /** why the offsets of the group are not read */
    String problem;

    SeatunnelKafkaSource(TaskDefinition task, PluginEnd end) {
        this.task = task;
        this.end = end;
    }

    String clusterKey() {
        return connKey != null && !connKey.isEmpty() ? "conn:" + connKey
                : "addr:" + connection.param("bootstrap_servers");
    }

    /**
     * @return whether the job starts from the committed offsets of its group
     */
    boolean fromGroupOffsets() {
        return DEFAULT_START_MODE.equals(startMode);
    }

    /**
     * @return the Kafka sources of the config of a task
     */
    static List<PluginEnd> parse(TaskDefinition task, StorageOperator storage) {
        ParsedJob job = SeatunnelLineageParser.parse(SeatunnelTaskConfigs.read(task, storage));
        return job.sources().stream().filter(end -> ConnectionType.KAFKA.name().equals(end.category()))
                .collect(Collectors.toList());
    }

    /**
     * @return the group, the topics and the cluster of a Kafka source of a task; {@link #problem} tells why the
     *         offsets of the group can not be read
     */
    static SeatunnelKafkaSource of(TaskDefinition task, PluginEnd end, SeatunnelObjectExpander expander) {
        SeatunnelKafkaSource source = new SeatunnelKafkaSource(task, end);
        Map<String, String> options = end.options();
        String group = options.getOrDefault("consumer.group", "").trim();
        source.group = group.isEmpty() ? DEFAULT_GROUP : group;
        String startMode = options.getOrDefault("start_mode", "").trim();
        source.startMode = startMode.isEmpty() ? DEFAULT_START_MODE : startMode.toLowerCase(Locale.ROOT);
        List<String> names = new ArrayList<>();
        List<String> patterns = new ArrayList<>();
        List<String> shown = new ArrayList<>();
        boolean parameterTopic = false;
        boolean missingTopic = false;
        for (DeclaredObject object : end.objects()) {
            if (object.mode() == LineageMode.LITERAL && object.table() != null) {
                names.add(object.table().table());
                shown.add(object.table().table());
            } else if (object.mode() == LineageMode.REGEX && object.pathRegex() != null) {
                patterns.add(object.pathRegex());
                shown.add(object.pathRegex() + " (pattern)");
            } else if (object.mode() == LineageMode.PARAM) {
                parameterTopic = true;
                shown.add(object.rule());
            } else {
                missingTopic = true;
                shown.add(object.rule());
            }
        }
        source.topics = new KafkaConsumerLag.Topics(names, patterns);
        source.topicsText = String.join(", ", shown);
        source.address = end.address();

        if (source.group.contains("${")) {
            source.problem = "the consumer.group is a parameter of the task, it is known when the task runs";
            return source;
        }
        if (parameterTopic) {
            source.problem = "the topic is a parameter of the task, it is known when the task runs";
            return source;
        }
        if (missingTopic || (names.isEmpty() && patterns.isEmpty())) {
            source.problem = "the Kafka source has no topic: set topic, or topic in each item of tables_configs or "
                    + "table_list";
            return source;
        }
        if ("false".equalsIgnoreCase(options.getOrDefault("commit_on_checkpoint", "true").trim())
                && !"true".equalsIgnoreCase(options.getOrDefault("kafka.config.enable.auto.commit", "").trim())) {
            source.problem = "commit_on_checkpoint is false and the offsets are not committed automatically: "
                    + "the group commits no offset, its lag can not be told";
            return source;
        }
        Optional<SeatunnelConnection> registered = expander.registeredOf(end);
        if (registered.isPresent()) {
            source.connection = registered.get();
            source.connKey = registered.get().key();
            return source;
        }
        String servers = options.getOrDefault("bootstrap.servers", "").trim();
        String protocol = options.getOrDefault("kafka.config.security.protocol", "PLAINTEXT").trim();
        if (servers.isEmpty() || servers.contains("${")) {
            source.problem = "the brokers are a parameter of the task or are not set";
        } else if (!"PLAINTEXT".equalsIgnoreCase(protocol)) {
            source.problem = "the brokers " + servers + " are not a registered SeaTunnel connection, the " + protocol
                    + " credentials are unknown: register the Kafka connection in the security center";
        } else {
            Map<String, String> params = new HashMap<>();
            params.put("bootstrap_servers", servers);
            params.put("security_protocol", "PLAINTEXT");
            source.connection = new SeatunnelConnection("", servers, ConnectionType.KAFKA, params,
                    Collections.emptyMap());
        }
        return source;
    }
}
