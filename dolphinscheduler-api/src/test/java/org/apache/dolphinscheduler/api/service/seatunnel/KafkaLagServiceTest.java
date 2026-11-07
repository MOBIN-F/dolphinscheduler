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
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaLagVO;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

public class KafkaLagServiceTest {

    private static final String SINK = "\nsink {\n  Console {}\n}\n";

    private final TaskDefinitionMapper taskDefinitionMapper = mock(TaskDefinitionMapper.class);
    private final WorkflowTaskRelationMapper workflowTaskRelationMapper = mock(WorkflowTaskRelationMapper.class);
    private final ProjectService projectService = mock(ProjectService.class);
    private final ProjectDao projectDao = mock(ProjectDao.class);
    private final SeatunnelConnectionService connectionService = mock(SeatunnelConnectionService.class);
    private final SeatunnelSyncRelationDao relationDao = mock(SeatunnelSyncRelationDao.class);

    /** the committed offset of partition 0 of orders, changed between two samples */
    private long ordersCommitted = 90;

    private final AtomicInteger reads = new AtomicInteger();

    private final List<String> readClusters = new ArrayList<>();

    private KafkaLagServiceImpl service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        Map<String, String> params = new HashMap<>();
        params.put("bootstrap_servers", "kafka1:9092");
        params.put("security_protocol", "SASL_PLAINTEXT");
        params.put("sasl_mechanism", "PLAIN");
        params.put("sasl_username", "etl");
        when(connectionService.allConnections()).thenReturn(Collections.singletonList(new SeatunnelConnection(
                "kafka_prod", "Kafka prod", ConnectionType.KAFKA, params,
                Collections.singletonMap("sasl_password", "secret"))));
        List<TaskDefinition> tasks = Arrays.asList(
                task(1, 1, "orders_to_pg", "bootstrap.servers = \"${stconn.kafka_prod.bootstrap_servers}\"\n"
                        + "    topic = \"orders\"\n    consumer.group = \"ds_seatunnel_1\""),
                task(2, 1, "logs_to_s3", "bootstrap.servers = \"kafka1:9092\"\n    topic = \"logs-.*\"\n"
                        + "    pattern = true"),
                task(3, 2, "param_group", "bootstrap.servers = \"kafka1:9092\"\n    topic = \"orders\"\n"
                        + "    consumer.group = \"${group}\""),
                task(4, 2, "no_commit", "bootstrap.servers = \"kafka1:9092\"\n    topic = \"orders\"\n"
                        + "    consumer.group = \"g4\"\n    commit_on_checkpoint = false"),
                task(5, 2, "other_cluster", "bootstrap.servers = \"other:9093\"\n    topic = \"orders\"\n"
                        + "    kafka.config = { security.protocol = SASL_SSL }"),
                task(6, 2, "logs_too", "bootstrap.servers = \"kafka1:9092\"\n    topic = \"logs-b\""),
                jdbcTask(7));
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL")).thenReturn(tasks);
        when(workflowTaskRelationMapper.queryByTaskCodes(any())).thenReturn(Collections.emptyList());
        Project one = new Project();
        one.setCode(1L);
        one.setName("etl");
        Project two = new Project();
        two.setCode(2L);
        two.setName("other");
        when(projectDao.queryByCodes(any())).thenReturn(Arrays.asList(one, two));
        when(relationDao.queryLastRuns(any())).thenReturn(Arrays.asList(run(1, 1), run(2, 7)));
        ObjectProvider<StorageOperator> storage = mock(ObjectProvider.class);
        service = new KafkaLagServiceImpl(taskDefinitionMapper, workflowTaskRelationMapper, projectService,
                projectDao, connectionService, relationDao, storage, new AiProperties(), connection -> groups -> {
                    reads.incrementAndGet();
                    readClusters.add(connection.key() + "@" + connection.param("bootstrap_servers") + " "
                            + groups.keySet());
                    Map<String, KafkaConsumerLag.GroupLag> lags = new HashMap<>();
                    for (String group : groups.keySet()) {
                        lags.put(group, lag(group));
                    }
                    return lags;
                });
    }

    private KafkaConsumerLag.GroupLag lag(String group) {
        if ("ds_seatunnel_1".equals(group)) {
            List<KafkaConsumerLag.PartitionLag> partitions = Arrays.asList(
                    new KafkaConsumerLag.PartitionLag("orders", 0, 100, ordersCommitted, 100 - ordersCommitted),
                    new KafkaConsumerLag.PartitionLag("orders", 1, 50, 50L, 0L));
            return new KafkaConsumerLag.GroupLag(group, 100 - ordersCommitted, ordersCommitted + 50, 2, 2,
                    partitions, Collections.emptyList(), null);
        }
        if ("data-ingestion".equals(group)) {
            List<KafkaConsumerLag.PartitionLag> partitions = Arrays.asList(
                    new KafkaConsumerLag.PartitionLag("withdraw_vfsc", 0, 30, 25L, 5L),
                    new KafkaConsumerLag.PartitionLag("withdraw_asic", 0, 40, 38L, 2L));
            return new KafkaConsumerLag.GroupLag(group, 7L, 63, 2, 2, partitions, Collections.emptyList(), null);
        }
        if (KafkaLagServiceImpl.DEFAULT_GROUP.equals(group)) {
            List<KafkaConsumerLag.PartitionLag> partitions = Arrays.asList(
                    new KafkaConsumerLag.PartitionLag("logs-a", 0, 10, 4L, 6L),
                    new KafkaConsumerLag.PartitionLag("logs-b", 0, 20, null, null));
            return new KafkaConsumerLag.GroupLag(group, 6L, 4, 2, 1, partitions, Collections.emptyList(), null);
        }
        return KafkaConsumerLag.GroupLag.class.cast(null);
    }

    private static TaskDefinition task(long code, long project, String name, String kafka) {
        Map<String, Object> params = new HashMap<>();
        params.put("useCustom", true);
        params.put("rawScript", "env {\n  job.mode = \"STREAMING\"\n}\nsource {\n  Kafka {\n    " + kafka
                + "\n    format = json\n  }\n}" + SINK);
        TaskDefinition task = new TaskDefinition();
        task.setCode(code);
        task.setVersion(1);
        task.setName(name);
        task.setProjectCode(project);
        task.setTaskType("SEATUNNEL");
        task.setTaskParams(JSONUtils.toJsonString(params));
        return task;
    }

    private static TaskDefinition jdbcTask(long code) {
        TaskDefinition task = task(code, 1, "jdbc", "topic = \"x\"");
        Map<String, Object> params = new HashMap<>();
        params.put("useCustom", true);
        params.put("rawScript",
                "source {\n  Jdbc {\n    url = \"jdbc:mysql://db:3306/app\"\n    query = \"select 1\"\n  }\n}"
                        + SINK);
        task.setTaskParams(JSONUtils.toJsonString(params));
        return task;
    }

    private static SeatunnelTaskRunStat run(long taskCode, int state) {
        SeatunnelTaskRunStat run = new SeatunnelTaskRunStat();
        run.setTaskCode(taskCode);
        run.setState(state);
        return run;
    }

    private static Map<Long, KafkaLagVO> byTask(List<KafkaLagVO> rows) {
        return rows.stream().collect(Collectors.toMap(KafkaLagVO::getTaskCode, row -> row, (a, b) -> a));
    }

    @Test
    public void testTheLagOfTheKafkaSources() {
        Map<Long, KafkaLagVO> rows = byTask(service.sampleNow(1_000_000L));
        Assertions.assertEquals(6, rows.size(), "the Jdbc task has no Kafka source");
        // one read for the cluster of the registered connection, the plaintext address of task 5 is SASL
        Assertions.assertEquals(1, reads.get(), readClusters.toString());

        KafkaLagVO orders = rows.get(1L);
        Assertions.assertEquals(KafkaLagVO.OK, orders.getStatus());
        Assertions.assertEquals(10L, orders.getTotalLag());
        Assertions.assertEquals("kafka_prod", orders.getConnKey());
        Assertions.assertEquals("RUNNING_EXECUTION", orders.getLastRunState());
        Assertions.assertEquals("etl", orders.getProjectName());
        Assertions.assertEquals(2, orders.getPartitionLags().size());
        Assertions.assertNull(orders.getLagChange());

        // no consumer.group: the default group of SeaTunnel, shared with task 6
        KafkaLagVO logs = rows.get(2L);
        Assertions.assertEquals(KafkaLagServiceImpl.DEFAULT_GROUP, logs.getConsumerGroup());
        Assertions.assertEquals(6L, logs.getTotalLag());
        Assertions.assertEquals("logs-.* (pattern)", logs.getTopics());
        Assertions.assertTrue(logs.getMessage().contains("used by 2 tasks"), logs.getMessage());
        // task 6 reads only logs-b, which has no committed offset
        Assertions.assertEquals(KafkaLagVO.NOT_COMMITTED, rows.get(6L).getStatus());
        Assertions.assertEquals(1, rows.get(6L).getPartitions());

        Assertions.assertEquals(KafkaLagVO.UNKNOWN, rows.get(3L).getStatus());
        Assertions.assertTrue(rows.get(3L).getMessage().contains("consumer.group is a parameter"));
        Assertions.assertTrue(rows.get(4L).getMessage().contains("commit_on_checkpoint is false"));
        Assertions.assertTrue(rows.get(5L).getMessage().contains("not a registered SeaTunnel connection"));

        // the largest lag first
        Assertions.assertEquals(1L, service.sampleNow(1_000_001L).get(0).getTaskCode());
    }

    @Test
    public void testTheTopicsOfTablesConfigs() {
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL")).thenReturn(Arrays.asList(
                task(11, 1, "withdraw", "bootstrap.servers = \"kafka1:9092\"\n"
                        + "    consumer.group = \"data-ingestion\"\n"
                        + "    kafka.config = {\n      security.protocol = \"SASL_SSL\"\n"
                        + "      sasl.mechanism = \"PLAIN\"\n"
                        + "      sasl.jaas.config = \"org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\\\"etl\\\" password=\\\"${stconn.kafka_prod.sasl_password}\\\";\"\n    }\n"
                        + "    tables_configs = [\n"
                        + "      { topic = \"withdraw_vfsc\", start_mode = \"earliest\", format = \"json\",\n"
                        + "        schema = { table = \"vfsc\", fields { data { id = \"bigint\" } } } },\n"
                        + "      { topic = \"withdraw_asic\", start_mode = \"earliest\", format = \"json\",\n"
                        + "        schema = { table = \"asic\", fields { data { id = \"bigint\" } } } }\n"
                        + "    ]"),
                task(12, 1, "no_topic", "bootstrap.servers = \"kafka1:9092\"\n    consumer.group = \"g12\"")));

        Map<Long, KafkaLagVO> rows = byTask(service.sampleNow(1_000_000L));
        KafkaLagVO withdraw = rows.get(11L);
        Assertions.assertEquals(KafkaLagVO.OK, withdraw.getStatus(), withdraw.getMessage());
        Assertions.assertEquals("withdraw_vfsc, withdraw_asic", withdraw.getTopics());
        Assertions.assertEquals("kafka_prod", withdraw.getConnKey());
        Assertions.assertEquals(7L, withdraw.getTotalLag());
        Assertions.assertEquals(2, withdraw.getPartitionLags().size());

        KafkaLagVO noTopic = rows.get(12L);
        Assertions.assertEquals(KafkaLagVO.UNKNOWN, noTopic.getStatus());
        Assertions.assertTrue(noTopic.getMessage().contains("has no topic"), noTopic.getMessage());
        Assertions.assertFalse(noTopic.getMessage().contains("parameter"), noTopic.getMessage());
    }

    @Test
    public void testTheChangeAndTheRate() {
        service.sampleNow(1_000_000L);
        ordersCommitted = 95;
        KafkaLagVO orders = byTask(service.sampleNow(1_010_000L)).get(1L);
        Assertions.assertEquals(5L, orders.getTotalLag());
        Assertions.assertEquals(-5L, orders.getLagChange());
        // 5 messages committed in 10 s
        Assertions.assertEquals(0.5, orders.getConsumeRate(), 0.0001);
    }

    @Test
    public void testVisibleAndRunningTasks() {
        User admin = new User();
        admin.setUserType(UserType.ADMIN_USER);
        Assertions.assertEquals(1, service.lags(admin, false).size(), "only task 1 runs");
        Assertions.assertEquals(6, service.lags(admin, true).size());

        User user = new User();
        user.setId(2);
        user.setUserType(UserType.GENERAL_USER);
        when(projectService.getAuthorizedProjectCodes(user)).thenReturn(Collections.singletonList(1L));
        Assertions.assertEquals(Arrays.asList(1L, 2L), service.lags(user, true).stream()
                .map(KafkaLagVO::getTaskCode).sorted().collect(Collectors.toList()));
        // cached: the cluster is read once
        Assertions.assertEquals(1, reads.get());
    }
}
