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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerLag;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartPlanVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartStatusVO;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowTaskRelation;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

public class SeatunnelKafkaOffsetServiceTest {

    private static final long PROJECT = 1L;

    private final TaskDefinitionMapper taskDefinitionMapper = mock(TaskDefinitionMapper.class);
    private final WorkflowTaskRelationMapper relationMapper = mock(WorkflowTaskRelationMapper.class);
    private final ProjectService projectService = mock(ProjectService.class);
    private final SeatunnelConnectionService connectionService = mock(SeatunnelConnectionService.class);
    private final SeatunnelSyncRelationDao relationDao = mock(SeatunnelSyncRelationDao.class);

    private final Map<Long, Integer> lastRuns = new HashMap<>();

    private final List<String> applied = new ArrayList<>();

    private SeatunnelKafkaOffsetServiceImpl service;

    private final User user = new User();

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        user.setUserName("alice");
        Map<String, String> params = new HashMap<>();
        params.put("bootstrap_servers", "kafka1:9092");
        params.put("security_protocol", "PLAINTEXT");
        when(connectionService.allConnections()).thenReturn(Collections.singletonList(new SeatunnelConnection(
                "kafka_prod", "Kafka prod", ConnectionType.KAFKA, params, Collections.emptyMap())));
        Map<Long, TaskDefinition> tasks = new HashMap<>();
        tasks.put(1L, task(1, "orders", "topic = \"orders\"\n    consumer.group = \"g1\"\n"
                + "    start_mode = \"group_offsets\""));
        tasks.put(2L, task(2, "latest", "topic = \"orders\"\n    consumer.group = \"g2\"\n    start_mode = latest"));
        tasks.put(3L, task(3, "param", "topic = \"orders\"\n    consumer.group = \"${group}\""));
        TaskDefinition shell = new TaskDefinition();
        shell.setCode(4L);
        shell.setProjectCode(PROJECT);
        shell.setTaskType("SHELL");
        tasks.put(4L, shell);
        when(taskDefinitionMapper.queryByCode(any(Long.class)))
                .thenAnswer(invocation -> tasks.get((Long) invocation.getArgument(0)));
        when(relationDao.queryLastRuns(any())).thenAnswer(invocation -> {
            List<SeatunnelTaskRunStat> runs = new ArrayList<>();
            for (Object code : (java.util.Collection<?>) invocation.getArgument(0)) {
                Integer state = lastRuns.get((Long) code);
                if (state != null) {
                    SeatunnelTaskRunStat run = new SeatunnelTaskRunStat();
                    run.setTaskCode((Long) code);
                    run.setState(state);
                    runs.add(run);
                }
            }
            return runs;
        });
        List<WorkflowTaskRelation> relations = new ArrayList<>();
        for (long code = 1; code <= 4; code++) {
            WorkflowTaskRelation relation = new WorkflowTaskRelation();
            relation.setPostTaskCode(code);
            relations.add(relation);
        }
        when(relationMapper.queryByWorkflowDefinitionCode(10L)).thenReturn(relations);
        ObjectProvider<StorageOperator> storage = mock(ObjectProvider.class);
        service = new SeatunnelKafkaOffsetServiceImpl(taskDefinitionMapper, relationMapper, projectService,
                connectionService, relationDao, storage, new AiProperties(),
                connection -> new SeatunnelKafkaOffsetServiceImpl.OffsetClient() {

                    @Override
                    public KafkaConsumerOffsets.Status read(String group, KafkaConsumerLag.Topics topics) {
                        Assertions.assertEquals("kafka_prod", connection.key());
                        Assertions.assertEquals(Collections.singletonList("orders"), topics.names());
                        return new KafkaConsumerOffsets.Status(group, Collections.singletonList(
                                new KafkaConsumerOffsets.PartitionOffsets("orders", 0, 0, 100, null, 1L)),
                                false, false, null, 1L, Collections.emptyList());
                    }

                    @Override
                    public KafkaConsumerOffsets.Plan preview(String group, KafkaConsumerLag.Topics topics,
                                                             KafkaConsumerOffsets.StartPosition position) {
                        return plan(group, position);
                    }

                    @Override
                    public KafkaConsumerOffsets.Plan apply(String group, KafkaConsumerLag.Topics topics,
                                                           KafkaConsumerOffsets.StartPosition position) {
                        applied.add(group + " " + position);
                        return plan(group, position);
                    }
                });
    }

    private static KafkaConsumerOffsets.Plan plan(String group, KafkaConsumerOffsets.StartPosition position) {
        return new KafkaConsumerOffsets.Plan(group, position, Collections.singletonList(
                new KafkaConsumerOffsets.PartitionPlan("orders", 0, null, 100, 0, 100)), 100, 0, 0);
    }

    private static TaskDefinition task(long code, String name, String kafka) {
        Map<String, Object> params = new HashMap<>();
        params.put("useCustom", true);
        params.put("rawScript", "env {\n  job.mode = \"STREAMING\"\n}\nsource {\n  Kafka {\n"
                + "    bootstrap.servers = \"${stconn.kafka_prod.bootstrap_servers}\"\n    " + kafka
                + "\n    format = json\n  }\n}\nsink {\n  Console {}\n}\n");
        TaskDefinition task = new TaskDefinition();
        task.setCode(code);
        task.setVersion(1);
        task.setName(name);
        task.setProjectCode(PROJECT);
        task.setTaskType("SEATUNNEL");
        task.setTaskParams(JSONUtils.toJsonString(params));
        return task;
    }

    @Test
    public void testStatus() {
        List<KafkaStartStatusVO> rows = service.status(user, PROJECT, 1L);
        Assertions.assertEquals(1, rows.size());
        KafkaStartStatusVO row = rows.get(0);
        Assertions.assertEquals("g1", row.getConsumerGroup());
        Assertions.assertTrue(row.isFromGroupOffsets());
        Assertions.assertNull(row.getProblem());
        Assertions.assertFalse(row.isInitialized());
        Assertions.assertEquals(1, row.getPartitions().size());
        // another project
        Assertions.assertThrows(ServiceException.class, () -> service.status(user, 2L, 1L));
    }

    @Test
    public void testStartCheckOfTheWorkflow() {
        List<KafkaStartStatusVO> rows = service.startCheck(user, PROJECT, 10L, Collections.emptyList());
        Assertions.assertEquals(3, rows.size(), "the shell task has no Kafka source");
        Map<Long, KafkaStartStatusVO> byTask = new HashMap<>();
        rows.forEach(row -> byTask.put(row.getTaskCode(), row));
        Assertions.assertFalse(byTask.get(2L).isFromGroupOffsets());
        Assertions.assertTrue(byTask.get(2L).getProblem().contains("start_mode is latest"));
        Assertions.assertTrue(byTask.get(3L).getProblem().contains("parameter"));
        Assertions.assertNull(byTask.get(3L).getPartitions(), "a parameter group is not read");
        // the tasks started only
        Assertions.assertEquals(1, service.startCheck(user, PROJECT, 10L, Arrays.asList(1L, 4L)).size());
    }

    @Test
    public void testApply() {
        lastRuns.put(1L, 7);
        KafkaStartPlanVO plan = service.apply(user, PROJECT, 1L, 0, "latest", null);
        Assertions.assertTrue(plan.isApplied());
        Assertions.assertEquals(100, plan.getSkipped());
        Assertions.assertEquals(Collections.singletonList("g1 LATEST"), applied);
        KafkaStartPlanVO preview = service.preview(user, PROJECT, 1L, 0, "TIMESTAMP", 1_700_000_000_000L);
        Assertions.assertFalse(preview.isApplied());
        Assertions.assertEquals(1_700_000_000_000L, preview.getTimestamp());
    }

    @Test
    public void testApplyRefused() {
        // running
        lastRuns.put(1L, 1);
        ServiceException running = Assertions.assertThrows(ServiceException.class,
                () -> service.apply(user, PROJECT, 1L, 0, "LATEST", null));
        Assertions.assertEquals(Status.SEATUNNEL_KAFKA_OFFSET_TASK_RUNNING.getCode(), running.getCode());
        // another start mode, a parameter group, no Kafka source
        for (long code : new long[]{2L, 3L}) {
            ServiceException error = Assertions.assertThrows(ServiceException.class,
                    () -> service.apply(user, PROJECT, code, 0, "LATEST", null));
            Assertions.assertEquals(Status.SEATUNNEL_KAFKA_OFFSET_NOT_SETTABLE.getCode(), error.getCode());
        }
        Assertions.assertThrows(ServiceException.class, () -> service.apply(user, PROJECT, 1L, 1, "LATEST", null));
        // a time is required
        lastRuns.put(1L, 7);
        Assertions.assertThrows(ServiceException.class,
                () -> service.apply(user, PROJECT, 1L, 0, "TIMESTAMP", null));
        Assertions.assertThrows(ServiceException.class, () -> service.apply(user, PROJECT, 1L, 0, "oldest", null));
        Assertions.assertTrue(applied.isEmpty());
    }
}
