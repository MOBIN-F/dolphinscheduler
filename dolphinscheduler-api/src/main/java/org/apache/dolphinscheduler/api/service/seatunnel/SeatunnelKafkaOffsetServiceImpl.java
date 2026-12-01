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
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerLag;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.security.HostGuard;
import org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartPlanVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartStatusVO;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.api.service.impl.BaseServiceImpl;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowTaskRelation;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * The start position of the Kafka sources of the SeaTunnel tasks, kept as the committed offsets of their consumer
 * groups. The groups, the topics and the clusters are read from the configs of the tasks as for their lag.
 */
@Slf4j
@Service
public class SeatunnelKafkaOffsetServiceImpl extends BaseServiceImpl implements SeatunnelKafkaOffsetService {

    /**
     * The reads are shown in the start dialog, which does not wait long for an unreachable cluster
     */
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(5);

    private static final Duration WRITE_TIMEOUT = Duration.ofSeconds(10);

    private static final ExecutorService READERS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "kafka-offset-reader");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * Reads and sets the offsets of the groups of a Kafka cluster
     */
    interface OffsetClient {

        KafkaConsumerOffsets.Status read(String group, KafkaConsumerLag.Topics topics);

        KafkaConsumerOffsets.Plan preview(String group, KafkaConsumerLag.Topics topics,
                                          KafkaConsumerOffsets.StartPosition position);

        KafkaConsumerOffsets.Plan apply(String group, KafkaConsumerLag.Topics topics,
                                        KafkaConsumerOffsets.StartPosition position);
    }

    private final TaskDefinitionMapper taskDefinitionMapper;
    private final WorkflowTaskRelationMapper workflowTaskRelationMapper;
    private final ProjectService projectService;
    private final SeatunnelConnectionService connectionService;
    private final SeatunnelSyncRelationDao relationDao;
    private final ObjectProvider<StorageOperator> storageOperator;
    private final HostGuard hostGuard;
    private final Function<SeatunnelConnection, OffsetClient> clients;

    @Autowired
    public SeatunnelKafkaOffsetServiceImpl(TaskDefinitionMapper taskDefinitionMapper,
                                           WorkflowTaskRelationMapper workflowTaskRelationMapper,
                                           ProjectService projectService,
                                           SeatunnelConnectionService connectionService,
                                           SeatunnelSyncRelationDao relationDao,
                                           ObjectProvider<StorageOperator> storageOperator,
                                           AiProperties aiProperties) {
        this(taskDefinitionMapper, workflowTaskRelationMapper, projectService, connectionService, relationDao,
                storageOperator, aiProperties, connection -> {
                    KafkaConsumerOffsets reader = new KafkaConsumerOffsets(READ_TIMEOUT);
                    KafkaConsumerOffsets writer = new KafkaConsumerOffsets(WRITE_TIMEOUT);
                    return new OffsetClient() {

                        @Override
                        public KafkaConsumerOffsets.Status read(String group, KafkaConsumerLag.Topics topics) {
                            return reader.read(connection, group, topics);
                        }

                        @Override
                        public KafkaConsumerOffsets.Plan preview(String group, KafkaConsumerLag.Topics topics,
                                                                 KafkaConsumerOffsets.StartPosition position) {
                            return reader.preview(connection, group, topics, position);
                        }

                        @Override
                        public KafkaConsumerOffsets.Plan apply(String group, KafkaConsumerLag.Topics topics,
                                                               KafkaConsumerOffsets.StartPosition position) {
                            return writer.apply(connection, group, topics, position);
                        }
                    };
                });
    }

    SeatunnelKafkaOffsetServiceImpl(TaskDefinitionMapper taskDefinitionMapper,
                                    WorkflowTaskRelationMapper workflowTaskRelationMapper,
                                    ProjectService projectService, SeatunnelConnectionService connectionService,
                                    SeatunnelSyncRelationDao relationDao,
                                    ObjectProvider<StorageOperator> storageOperator, AiProperties aiProperties,
                                    Function<SeatunnelConnection, OffsetClient> clients) {
        this.taskDefinitionMapper = taskDefinitionMapper;
        this.workflowTaskRelationMapper = workflowTaskRelationMapper;
        this.projectService = projectService;
        this.connectionService = connectionService;
        this.relationDao = relationDao;
        this.storageOperator = storageOperator;
        this.hostGuard = new HostGuard(aiProperties.getHttpSample().getDeniedHosts(), false);
        this.clients = clients;
    }

    @Override
    public List<KafkaStartStatusVO> status(User loginUser, long projectCode, long taskCode) {
        projectService.checkProjectAndAuthThrowException(loginUser, projectCode,
                ApiFuncIdentificationConstant.TASK_DEFINITION);
        TaskDefinition task = task(projectCode, taskCode);
        return statuses(Collections.singletonList(task));
    }

    @Override
    public List<KafkaStartStatusVO> startCheck(User loginUser, long projectCode, long workflowCode,
                                               List<Long> taskCodes) {
        projectService.checkProjectAndAuthThrowException(loginUser, projectCode,
                ApiFuncIdentificationConstant.WORKFLOW_DEFINITION);
        Set<Long> codes = new LinkedHashSet<>();
        if (taskCodes == null || taskCodes.isEmpty()) {
            for (WorkflowTaskRelation relation : workflowTaskRelationMapper
                    .queryByWorkflowDefinitionCode(workflowCode)) {
                codes.add(relation.getPostTaskCode());
            }
        } else {
            codes.addAll(taskCodes);
        }
        List<TaskDefinition> tasks = new ArrayList<>();
        for (Long code : codes) {
            TaskDefinition task = taskDefinitionMapper.queryByCode(code);
            if (task != null && task.getProjectCode() == projectCode
                    && KafkaLagServiceImpl.SEATUNNEL.equals(task.getTaskType())) {
                tasks.add(task);
            }
        }
        return statuses(tasks);
    }

    @Override
    public KafkaStartPlanVO preview(User loginUser, long projectCode, long taskCode, int sourceIndex, String kind,
                                    Long timestamp) {
        projectService.checkProjectAndAuthThrowException(loginUser, projectCode,
                ApiFuncIdentificationConstant.TASK_DEFINITION);
        SeatunnelKafkaSource source = settable(task(projectCode, taskCode), sourceIndex);
        KafkaConsumerOffsets.StartPosition position = position(kind, timestamp);
        try {
            return plan(taskCode, clients.apply(source.connection).preview(source.group, source.topics, position),
                    false);
        } catch (IllegalStateException | IllegalArgumentException e) {
            throw new ServiceException(Status.SEATUNNEL_KAFKA_OFFSET_ERROR, e.getMessage());
        }
    }

    @Override
    public KafkaStartPlanVO apply(User loginUser, long projectCode, long taskCode, int sourceIndex, String kind,
                                  Long timestamp) {
        projectService.checkProjectAndAuthThrowException(loginUser, projectCode, ApiFuncIdentificationConstant.RERUN);
        TaskDefinition task = task(projectCode, taskCode);
        SeatunnelKafkaSource source = settable(task, sourceIndex);
        KafkaConsumerOffsets.StartPosition position = position(kind, timestamp);
        // the job of a running task commits its own offsets at its next checkpoint
        SeatunnelTaskRunStat run = lastRun(taskCode);
        if (run != null && !TaskExecutionStatus.of(run.getState()).isFinished()) {
            throw new ServiceException(Status.SEATUNNEL_KAFKA_OFFSET_TASK_RUNNING, task.getName());
        }
        KafkaConsumerOffsets.Plan plan;
        try {
            plan = clients.apply(source.connection).apply(source.group, source.topics, position);
        } catch (IllegalStateException | IllegalArgumentException e) {
            throw new ServiceException(Status.SEATUNNEL_KAFKA_OFFSET_ERROR, e.getMessage());
        }
        log.info("Kafka offsets of the group {} of the SeaTunnel task {} set to {} by {}: {} skipped, {} read again",
                source.group, task.getName(), position, loginUser.getUserName(), plan.skipped(), plan.reread());
        return plan(taskCode, plan, true);
    }

    private TaskDefinition task(long projectCode, long taskCode) {
        TaskDefinition task = taskDefinitionMapper.queryByCode(taskCode);
        if (task == null || task.getProjectCode() != projectCode) {
            throw new ServiceException(Status.TASK_DEFINE_NOT_EXIST, taskCode);
        }
        return task;
    }

    private SeatunnelTaskRunStat lastRun(long taskCode) {
        List<SeatunnelTaskRunStat> runs = relationDao.queryLastRuns(Collections.singletonList(taskCode));
        return runs == null || runs.isEmpty() ? null : runs.get(0);
    }

    private List<SeatunnelKafkaSource> sources(TaskDefinition task) {
        if (!KafkaLagServiceImpl.SEATUNNEL.equals(task.getTaskType())) {
            return Collections.emptyList();
        }
        List<PluginEnd> ends;
        try {
            ends = SeatunnelKafkaSource.parse(task, storageOperator.getIfAvailable());
        } catch (Exception e) {
            log.debug("Read the config of the SeaTunnel task {} failed", task.getCode(), e);
            return Collections.emptyList();
        }
        SeatunnelObjectExpander expander = new SeatunnelObjectExpander(connectionService.allConnections(),
                (connection, parent) -> Collections.emptyList(), hostGuard);
        return ends.stream().map(end -> SeatunnelKafkaSource.of(task, end, expander)).collect(Collectors.toList());
    }

    /**
     * @return the source whose start position can be set
     */
    private SeatunnelKafkaSource settable(TaskDefinition task, int sourceIndex) {
        List<SeatunnelKafkaSource> sources = sources(task);
        if (sourceIndex < 0 || sourceIndex >= sources.size()) {
            throw new ServiceException(Status.SEATUNNEL_KAFKA_OFFSET_NOT_SETTABLE,
                    "the task " + task.getName() + " has no Kafka source");
        }
        SeatunnelKafkaSource source = sources.get(sourceIndex);
        String problem = problem(source);
        if (problem != null) {
            throw new ServiceException(Status.SEATUNNEL_KAFKA_OFFSET_NOT_SETTABLE, problem);
        }
        return source;
    }

    /**
     * @return why the start position of the source can not be set, null when it can
     */
    static String problem(SeatunnelKafkaSource source) {
        if (source.problem != null) {
            return source.problem;
        }
        if (!source.fromGroupOffsets()) {
            return "start_mode is " + source.startMode + ": every start of the job starts from it, set start_mode = "
                    + "\"group_offsets\" to start from the offsets of the group";
        }
        if (source.connection == null) {
            return "the Kafka cluster of the source is unknown";
        }
        return null;
    }

    private List<KafkaStartStatusVO> statuses(List<TaskDefinition> tasks) {
        List<KafkaStartStatusVO> rows = new ArrayList<>();
        List<CompletableFuture<Void>> reads = new ArrayList<>();
        for (TaskDefinition task : tasks) {
            List<SeatunnelKafkaSource> sources = sources(task);
            if (sources.isEmpty()) {
                continue;
            }
            SeatunnelTaskRunStat run = lastRun(task.getCode());
            for (int i = 0; i < sources.size(); i++) {
                SeatunnelKafkaSource source = sources.get(i);
                KafkaStartStatusVO row = new KafkaStartStatusVO();
                row.setTaskCode(task.getCode());
                row.setTaskName(task.getName());
                row.setSourceIndex(i);
                row.setConsumerGroup(source.group);
                row.setTopics(source.topicsText);
                row.setConnKey(source.connKey);
                row.setStartMode(source.startMode);
                row.setFromGroupOffsets(source.fromGroupOffsets());
                row.setProblem(problem(source));
                if (run != null) {
                    TaskExecutionStatus state = TaskExecutionStatus.of(run.getState());
                    row.setLastRunState(state.name());
                    row.setRunning(!state.isFinished());
                }
                rows.add(row);
                if (source.problem == null && source.connection != null) {
                    reads.add(CompletableFuture.runAsync(() -> fill(row, source), READERS));
                }
            }
        }
        CompletableFuture.allOf(reads.toArray(new CompletableFuture[0])).join();
        return rows;
    }

    private void fill(KafkaStartStatusVO row, SeatunnelKafkaSource source) {
        KafkaConsumerOffsets.Status status;
        try {
            status = clients.apply(source.connection).read(source.group, source.topics);
        } catch (Exception e) {
            row.setError(e.getMessage());
            return;
        }
        row.setInitialized(status.initialized());
        row.setExpired(status.expired());
        row.setTotalLag(status.totalLag());
        row.setEarliestTime(status.earliestTime());
        row.setMissingTopics(status.missingTopics());
        List<KafkaStartStatusVO.Partition> partitions = new ArrayList<>();
        for (KafkaConsumerOffsets.PartitionOffsets offsets : status.partitions()) {
            KafkaStartStatusVO.Partition partition = new KafkaStartStatusVO.Partition();
            partition.setTopic(offsets.topic());
            partition.setPartition(offsets.partition());
            partition.setEarliest(offsets.earliest());
            partition.setEnd(offsets.end());
            partition.setCommitted(offsets.committed());
            partition.setLag(offsets.lag());
            partition.setEarliestTime(offsets.earliestTime());
            partition.setExpired(offsets.expired());
            partitions.add(partition);
        }
        row.setPartitions(partitions);
    }

    static KafkaConsumerOffsets.StartPosition position(String kind, Long timestamp) {
        KafkaConsumerOffsets.Kind value;
        try {
            value = KafkaConsumerOffsets.Kind.valueOf(kind == null ? "" : kind.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new ServiceException(Status.REQUEST_PARAMS_NOT_VALID_ERROR, "kind");
        }
        try {
            return new KafkaConsumerOffsets.StartPosition(value,
                    value == KafkaConsumerOffsets.Kind.TIMESTAMP ? timestamp : null);
        } catch (IllegalArgumentException e) {
            throw new ServiceException(Status.REQUEST_PARAMS_NOT_VALID_ERROR, "timestamp");
        }
    }

    private static KafkaStartPlanVO plan(long taskCode, KafkaConsumerOffsets.Plan plan, boolean applied) {
        KafkaStartPlanVO vo = new KafkaStartPlanVO();
        vo.setTaskCode(taskCode);
        vo.setConsumerGroup(plan.group());
        vo.setKind(plan.position().kind().name());
        vo.setTimestamp(plan.position().timestamp());
        vo.setSkipped(plan.skipped());
        vo.setReread(plan.reread());
        vo.setPending(plan.pending());
        vo.setApplied(applied);
        List<KafkaStartPlanVO.Partition> partitions = new ArrayList<>();
        for (KafkaConsumerOffsets.PartitionPlan partitionPlan : plan.partitions()) {
            KafkaStartPlanVO.Partition partition = new KafkaStartPlanVO.Partition();
            partition.setTopic(partitionPlan.topic());
            partition.setPartition(partitionPlan.partition());
            partition.setCommitted(partitionPlan.committed());
            partition.setTarget(partitionPlan.target());
            partition.setEarliest(partitionPlan.earliest());
            partition.setEnd(partitionPlan.end());
            partitions.add(partition);
        }
        vo.setPartitions(partitions);
        return vo;
    }
}
