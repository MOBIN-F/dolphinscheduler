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

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerLag;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.DeclaredObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.LineageMode;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.ParsedJob;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelLineageParser;
import org.apache.dolphinscheduler.ai.security.HostGuard;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaLagVO;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.api.service.impl.BaseServiceImpl;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowTaskRelation;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * Samples the consumer group lag of the Kafka sources of the SeaTunnel tasks: the groups and the topics from the
 * configs of the tasks, the offsets from the Kafka clusters with the registered connections.
 */
@Slf4j
@Service
public class KafkaLagServiceImpl extends BaseServiceImpl implements KafkaLagService {

    static final String SEATUNNEL = "SEATUNNEL";

    /**
     * The group of a Kafka source of SeaTunnel without consumer.group
     */
    static final String DEFAULT_GROUP = "SeaTunnel-Consumer-Group";

    private static final long CACHE_MILLIS = 30_000;

    private static final Duration KAFKA_TIMEOUT = Duration.ofSeconds(5);

    private static final ExecutorService READERS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "kafka-lag-reader");
        thread.setDaemon(true);
        return thread;
    });

    private final TaskDefinitionMapper taskDefinitionMapper;
    private final WorkflowTaskRelationMapper workflowTaskRelationMapper;
    private final ProjectService projectService;
    private final ProjectDao projectDao;
    private final SeatunnelConnectionService connectionService;
    private final SeatunnelSyncRelationDao relationDao;
    private final ObjectProvider<StorageOperator> storageOperator;
    private final HostGuard hostGuard;
    private final Function<SeatunnelConnection, LagReader> readers;

    /**
     * The Kafka sources of each task, by task code, parsed again when the task changes
     */
    private final Map<Long, ParsedSources> parsed = new ConcurrentHashMap<>();

    private volatile List<KafkaLagVO> sampled;

    private volatile long sampledAt;

    /**
     * The total lag and the committed offsets of the previous sample, by source, for the change and the rate
     */
    private final Map<String, long[]> previous = new ConcurrentHashMap<>();

    @Autowired
    public KafkaLagServiceImpl(TaskDefinitionMapper taskDefinitionMapper,
                               WorkflowTaskRelationMapper workflowTaskRelationMapper, ProjectService projectService,
                               ProjectDao projectDao, SeatunnelConnectionService connectionService,
                               SeatunnelSyncRelationDao relationDao, ObjectProvider<StorageOperator> storageOperator,
                               AiProperties aiProperties) {
        this(taskDefinitionMapper, workflowTaskRelationMapper, projectService, projectDao, connectionService,
                relationDao, storageOperator, aiProperties, connection -> {
                    KafkaConsumerLag lag = new KafkaConsumerLag(KAFKA_TIMEOUT);
                    return groups -> lag.read(connection, groups);
                });
    }

    KafkaLagServiceImpl(TaskDefinitionMapper taskDefinitionMapper,
                        WorkflowTaskRelationMapper workflowTaskRelationMapper, ProjectService projectService,
                        ProjectDao projectDao, SeatunnelConnectionService connectionService,
                        SeatunnelSyncRelationDao relationDao, ObjectProvider<StorageOperator> storageOperator,
                        AiProperties aiProperties, Function<SeatunnelConnection, LagReader> readers) {
        this.taskDefinitionMapper = taskDefinitionMapper;
        this.workflowTaskRelationMapper = workflowTaskRelationMapper;
        this.projectService = projectService;
        this.projectDao = projectDao;
        this.connectionService = connectionService;
        this.relationDao = relationDao;
        this.storageOperator = storageOperator;
        this.hostGuard = new HostGuard(aiProperties.getHttpSample().getDeniedHosts(), false);
        this.readers = readers;
    }

    /**
     * Reads the lag of the groups of a Kafka cluster
     */
    interface LagReader {

        Map<String, KafkaConsumerLag.GroupLag> read(Map<String, KafkaConsumerLag.Topics> groups);
    }

    @Override
    public List<KafkaLagVO> lags(User loginUser, boolean all) {
        List<Long> visible = isAdmin(loginUser) ? null : projectService.getAuthorizedProjectCodes(loginUser);
        return sample().stream()
                .filter(row -> visible == null || visible.contains(row.getProjectCode()))
                .filter(row -> all || TaskExecutionStatus.RUNNING_EXECUTION.name().equals(row.getLastRunState()))
                .collect(Collectors.toList());
    }

    private List<KafkaLagVO> sample() {
        List<KafkaLagVO> rows = sampled;
        if (rows != null && System.currentTimeMillis() - sampledAt < CACHE_MILLIS) {
            return rows;
        }
        synchronized (this) {
            if (sampled != null && System.currentTimeMillis() - sampledAt < CACHE_MILLIS) {
                return sampled;
            }
            long now = System.currentTimeMillis();
            sampled = sampleNow(now);
            sampledAt = now;
            return sampled;
        }
    }

    List<KafkaLagVO> sampleNow(long now) {
        List<TaskDefinition> tasks = taskDefinitionMapper.queryDefinitionsByTaskType(SEATUNNEL);
        Set<Long> existing = tasks.stream().map(TaskDefinition::getCode).collect(Collectors.toSet());
        parsed.keySet().retainAll(existing);

        List<SeatunnelConnection> connections = connectionService.allConnections();
        SeatunnelObjectExpander expander =
                new SeatunnelObjectExpander(connections, (connection, parent) -> Collections.emptyList(), hostGuard);
        List<Source> sources = new ArrayList<>();
        for (TaskDefinition task : tasks) {
            for (PluginEnd end : sources(task)) {
                sources.add(source(task, end, expander));
            }
        }
        if (sources.isEmpty()) {
            previous.clear();
            return Collections.emptyList();
        }

        List<Long> taskCodes = sources.stream().map(source -> source.task.getCode()).distinct()
                .collect(Collectors.toList());
        Map<Long, SeatunnelTaskRunStat> runs = new HashMap<>();
        for (SeatunnelTaskRunStat run : relationDao.queryLastRuns(taskCodes)) {
            runs.put(run.getTaskCode(), run);
        }
        Map<Long, String> projects = new HashMap<>();
        for (Project project : projectDao.queryByCodes(sources.stream().map(source -> source.task.getProjectCode())
                .collect(Collectors.toSet()))) {
            projects.put(project.getCode(), project.getName());
        }
        Map<Long, Long> workflows = new HashMap<>();
        for (WorkflowTaskRelation relation : workflowTaskRelationMapper
                .queryByTaskCodes(taskCodes.toArray(new Long[0]))) {
            workflows.putIfAbsent(relation.getPostTaskCode(), relation.getWorkflowDefinitionCode());
        }

        // the groups of each Kafka cluster, read at the same time
        Map<String, List<Source>> byCluster = new LinkedHashMap<>();
        sources.stream().filter(source -> source.connection != null)
                .forEach(source -> byCluster.computeIfAbsent(source.clusterKey(), key -> new ArrayList<>())
                        .add(source));
        Map<String, CompletableFuture<Map<String, KafkaConsumerLag.GroupLag>>> reads = new LinkedHashMap<>();
        byCluster.forEach((cluster, members) -> {
            Map<String, KafkaConsumerLag.Topics> groups = new LinkedHashMap<>();
            for (Source source : members) {
                KafkaConsumerLag.Topics topics = groups.get(source.group);
                groups.put(source.group, topics == null ? source.topics : merge(topics, source.topics));
            }
            SeatunnelConnection connection = members.get(0).connection;
            reads.put(cluster, CompletableFuture.supplyAsync(() -> readers.apply(connection).read(groups), READERS));
        });

        // the groups read by more than one task: their offsets are shared
        Map<String, Set<Long>> groupTasks = new HashMap<>();
        for (Source source : sources) {
            if (source.connection != null) {
                groupTasks.computeIfAbsent(source.clusterKey() + "|" + source.group, key -> new LinkedHashSet<>())
                        .add(source.task.getCode());
            }
        }

        List<KafkaLagVO> rows = new ArrayList<>();
        Set<String> sampledKeys = new LinkedHashSet<>();
        for (Source source : sources) {
            KafkaLagVO row = row(source, runs.get(source.task.getCode()), projects, workflows, now);
            if (source.connection != null) {
                KafkaConsumerLag.GroupLag lag;
                try {
                    lag = reads.get(source.clusterKey()).join().get(source.group);
                } catch (Exception e) {
                    lag = null;
                    row.setStatus(KafkaLagVO.ERROR);
                    row.setMessage(SeatunnelObjectExpander.message(e));
                }
                if (lag != null) {
                    fill(row, source, lag, now, sampledKeys);
                }
                Set<Long> sharing = groupTasks.get(source.clusterKey() + "|" + source.group);
                if (sharing != null && sharing.size() > 1 && row.getMessage() == null) {
                    row.setMessage("the consumer group is used by " + sharing.size()
                            + " tasks, their offsets affect each other: give each task its own consumer.group");
                }
            }
            rows.add(row);
        }
        previous.keySet().retainAll(sampledKeys);
        rows.sort(Comparator.comparing((KafkaLagVO row) -> row.getTotalLag() == null ? -1L : row.getTotalLag())
                .reversed());
        return Collections.unmodifiableList(rows);
    }

    /**
     * @return the Kafka sources of the latest version of the task, parsed once per version
     */
    private List<PluginEnd> sources(TaskDefinition task) {
        ParsedSources cached = parsed.get(task.getCode());
        if (cached != null && cached.version == task.getVersion()) {
            return cached.sources;
        }
        List<PluginEnd> sources;
        try {
            ParsedJob job = SeatunnelLineageParser.parse(
                    SeatunnelTaskConfigs.read(task, storageOperator.getIfAvailable()));
            sources = job.sources().stream().filter(end -> ConnectionType.KAFKA.name().equals(end.category()))
                    .collect(Collectors.toList());
        } catch (Exception e) {
            log.debug("Read the config of the SeaTunnel task {} failed", task.getCode(), e);
            sources = Collections.emptyList();
        }
        parsed.put(task.getCode(), new ParsedSources(task.getVersion(), sources));
        return sources;
    }

    private static Source source(TaskDefinition task, PluginEnd end, SeatunnelObjectExpander expander) {
        Source source = new Source(task, end);
        Map<String, String> options = end.options();
        String group = options.getOrDefault("consumer.group", "").trim();
        source.group = group.isEmpty() ? DEFAULT_GROUP : group;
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

    private static KafkaLagVO row(Source source, SeatunnelTaskRunStat run, Map<Long, String> projects,
                                  Map<Long, Long> workflows, long now) {
        KafkaLagVO row = new KafkaLagVO();
        row.setTaskCode(source.task.getCode());
        row.setTaskName(source.task.getName());
        row.setProjectCode(source.task.getProjectCode());
        row.setProjectName(projects.get(source.task.getProjectCode()));
        row.setWorkflowCode(workflows.get(source.task.getCode()));
        if (run != null) {
            row.setLastRunState(state(run.getState()));
            row.setLastRunStartTime(run.getStartTime());
        }
        row.setConnKey(source.connKey);
        row.setAddress(source.address);
        row.setConsumerGroup(source.group);
        row.setTopics(source.topicsText);
        row.setSampledAt(now);
        if (source.problem != null) {
            row.setStatus(KafkaLagVO.UNKNOWN);
            row.setMessage(source.problem);
        }
        return row;
    }

    /**
     * Fills the lag of the topics of the source, the group may read more topics for other tasks
     */
    private void fill(KafkaLagVO row, Source source, KafkaConsumerLag.GroupLag lag, long now,
                      Set<String> sampledKeys) {
        if (lag.error() != null) {
            row.setStatus(KafkaLagVO.ERROR);
            row.setMessage(lag.error());
            return;
        }
        List<Pattern> patterns = source.topics.patterns().stream().map(Pattern::compile).collect(Collectors.toList());
        long total = 0;
        long committed = 0;
        int withOffset = 0;
        for (KafkaConsumerLag.PartitionLag partition : lag.partitionLags()) {
            if (!source.topics.names().contains(partition.topic())
                    && patterns.stream().noneMatch(p -> p.matcher(partition.topic()).matches())) {
                continue;
            }
            KafkaLagVO.PartitionLag item = new KafkaLagVO.PartitionLag();
            item.setTopic(partition.topic());
            item.setPartition(partition.partition());
            item.setEndOffset(partition.endOffset());
            item.setCommittedOffset(partition.committed());
            item.setLag(partition.lag());
            row.getPartitionLags().add(item);
            if (partition.committed() != null) {
                withOffset++;
                total += partition.lag();
                committed += partition.committed();
            }
        }
        row.setPartitions(row.getPartitionLags().size());
        row.setCommittedPartitions(withOffset);
        List<String> missing = lag.missingTopics().stream().filter(source.topics.names()::contains)
                .collect(Collectors.toList());
        if (withOffset == 0) {
            row.setStatus(KafkaLagVO.NOT_COMMITTED);
            row.setMessage(missing.isEmpty()
                    ? "the group committed no offset yet, e.g. the job never ran or did not finish a checkpoint"
                    : "topic " + String.join(", ", missing) + " not found in the Kafka cluster");
            return;
        }
        row.setStatus(KafkaLagVO.OK);
        row.setTotalLag(total);
        if (!missing.isEmpty()) {
            row.setMessage("topic " + String.join(", ", missing) + " not found in the Kafka cluster");
        }
        String key = source.task.getCode() + "|" + source.clusterKey() + "|" + source.group + "|"
                + source.topicsText;
        sampledKeys.add(key);
        long[] last = previous.put(key, new long[]{total, committed, now});
        if (last != null && now > last[2]) {
            row.setLagChange(total - last[0]);
            row.setConsumeRate(Math.max(0, committed - last[1]) * 1000.0 / (now - last[2]));
        }
    }

    private static KafkaConsumerLag.Topics merge(KafkaConsumerLag.Topics a, KafkaConsumerLag.Topics b) {
        Set<String> names = new LinkedHashSet<>(a.names());
        names.addAll(b.names());
        Set<String> patterns = new LinkedHashSet<>(a.patterns());
        patterns.addAll(b.patterns());
        return new KafkaConsumerLag.Topics(new ArrayList<>(names), new ArrayList<>(patterns));
    }

    private static String state(int code) {
        try {
            return TaskExecutionStatus.of(code).name();
        } catch (IllegalArgumentException e) {
            return String.valueOf(code);
        }
    }

    private static final class ParsedSources {

        final int version;
        final List<PluginEnd> sources;

        ParsedSources(int version, List<PluginEnd> sources) {
            this.version = version;
            this.sources = sources;
        }
    }

    /**
     * A Kafka source of a task, with its group, its topics and the connection to its cluster
     */
    private static final class Source {

        final TaskDefinition task;
        final PluginEnd end;
        String group;
        KafkaConsumerLag.Topics topics;
        String topicsText;
        String address;
        String connKey;
        SeatunnelConnection connection;
        /** why the lag is not read */
        String problem;

        Source(TaskDefinition task, PluginEnd end) {
            this.task = task;
            this.end = end;
        }

        String clusterKey() {
            return connKey != null && !connKey.isEmpty() ? "conn:" + connKey
                    : "addr:" + connection.param(
                            "bootstrap_servers");
        }
    }
}
