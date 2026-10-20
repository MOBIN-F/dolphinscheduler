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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.BrowseNode;
import org.apache.dolphinscheduler.ai.connection.ConnectionBrowser;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRefreshResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncTask;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowTaskRelation;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncTaskDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

public class SeatunnelSyncServiceTest {

    private final SeatunnelSyncRelationDao relationDao = mock(SeatunnelSyncRelationDao.class);
    private final SeatunnelSyncTaskDao syncTaskDao = mock(SeatunnelSyncTaskDao.class);
    private final TaskDefinitionMapper taskDefinitionMapper = mock(TaskDefinitionMapper.class);
    private final WorkflowTaskRelationMapper workflowTaskRelationMapper = mock(WorkflowTaskRelationMapper.class);
    private final ProjectService projectService = mock(ProjectService.class);
    private final SeatunnelConnectionService connectionService = mock(SeatunnelConnectionService.class);
    private final ConnectionBrowser kafkaBrowser = mock(ConnectionBrowser.class);
    private final TransactionTemplate transactionTemplate = mock(TransactionTemplate.class);
    private final Map<Long, List<SeatunnelSyncRelation>> saved = new HashMap<>();
    private final Map<Long, SeatunnelSyncTask> states = new HashMap<>();
    private final User admin = new User();
    private final User user = new User();
    private SeatunnelSyncServiceImpl service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception {
        ObjectProvider<StorageOperator> storage = mock(ObjectProvider.class);
        when(kafkaBrowser.supports(ConnectionType.KAFKA)).thenReturn(true);
        when(transactionTemplate.execute(any())).thenAnswer(
                invocation -> ((TransactionCallback<Object>) invocation.getArgument(0)).doInTransaction(null));
        service = new SeatunnelSyncServiceImpl(relationDao, syncTaskDao, taskDefinitionMapper,
                workflowTaskRelationMapper, projectService, connectionService,
                Collections.singletonList(kafkaBrowser), new AiProperties(), storage, transactionTemplate);
        admin.setId(1);
        admin.setUserType(UserType.ADMIN_USER);
        user.setId(2);
        user.setUserType(UserType.GENERAL_USER);
        Map<String, String> params = new HashMap<>();
        params.put("bootstrap_servers", "k1:9092");
        when(connectionService.allConnections()).thenReturn(Collections.singletonList(
                new SeatunnelConnection("kafka_prod", "prod", ConnectionType.KAFKA, params, Collections.emptyMap())));
        WorkflowTaskRelation relation = new WorkflowTaskRelation();
        relation.setPostTaskCode(10L);
        relation.setWorkflowDefinitionCode(100L);
        when(workflowTaskRelationMapper.queryByTaskCodes(any())).thenReturn(Collections.singletonList(relation));
        doReplace();
    }

    private void doReplace() {
        org.mockito.Mockito.doAnswer(invocation -> {
            saved.put(invocation.getArgument(0), new ArrayList<>(invocation.getArgument(1)));
            return null;
        }).when(relationDao).replace(anyLong(), any());
        org.mockito.Mockito.doAnswer(invocation -> {
            SeatunnelSyncTask task = invocation.getArgument(0);
            states.put(task.getTaskCode(), task);
            return null;
        }).when(syncTaskDao).save(any());
        when(relationDao.queryByTaskCode(anyLong()))
                .thenAnswer(invocation -> saved.getOrDefault((Long) invocation.getArgument(0),
                        Collections.emptyList()));
    }

    private static TaskDefinition task(long code, long projectCode, String script) {
        TaskDefinition task = new TaskDefinition();
        task.setCode(code);
        task.setName("task_" + code);
        task.setVersion(3);
        task.setProjectCode(projectCode);
        task.setTaskType("SEATUNNEL");
        Map<String, Object> params = new HashMap<>();
        params.put("useCustom", true);
        params.put("rawScript", script);
        task.setTaskParams(JSONUtils.toJsonString(params));
        return task;
    }

    private static final String KAFKA_PATTERN = "source { Kafka {\n bootstrap.servers = \"k1:9092\"\n"
            + " topic = \"orders_.*\"\n pattern = true\n } }\n"
            + "sink { Jdbc {\n url = \"jdbc:mysql://m1:3306/ods\"\n table = \"${table_name}\"\n } }";

    private static List<BrowseNode> topics(String... names) {
        return Arrays.stream(names).map(name -> new BrowseNode(name, name, true)).collect(Collectors.toList());
    }

    @Test
    public void testRefreshExpandsAndKeepsTheLastResultOnFailure() throws Exception {
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL"))
                .thenReturn(Collections.singletonList(task(10L, 1L, KAFKA_PATTERN)));
        when(kafkaBrowser.list(any(), eq(""))).thenReturn(topics("orders_a", "orders_b", "users"));

        SeatunnelSyncRefreshResult result = service.refresh(admin, null);
        Assertions.assertEquals(1, result.getOkCount());
        List<SeatunnelSyncRelation> relations = saved.get(10L);
        Assertions.assertEquals(Arrays.asList("orders_a->orders_a", "orders_b->orders_b"), relations.stream()
                .map(relation -> relation.getSourceObjectName() + "->" + relation.getSinkObjectName())
                .collect(Collectors.toList()));
        SeatunnelSyncRelation first = relations.get(0);
        Assertions.assertEquals("kafka_prod", first.getSourceConnKey());
        Assertions.assertEquals("REGEX", first.getSourceMode());
        Assertions.assertEquals(100L, first.getWorkflowCode());
        Assertions.assertEquals(SeatunnelSyncRelation.FRESH, first.getStale());
        Assertions.assertEquals(3, states.get(10L).getTaskVersion());

        // The cluster is down: the topics of the last refresh are kept
        when(kafkaBrowser.list(any(), eq(""))).thenThrow(new IllegalStateException("Timed out waiting for a node"));
        result = service.refresh(admin, Collections.singletonList(10L));
        Assertions.assertEquals(1, result.getPartialCount());
        Assertions.assertTrue(result.getProblems().get(0).contains("Timed out"), result.getProblems().toString());
        Assertions.assertEquals(SeatunnelSyncTask.PARTIAL, states.get(10L).getRefreshStatus());
        Assertions.assertEquals(Arrays.asList("orders_a", "orders_b"), saved.get(10L).stream()
                .map(SeatunnelSyncRelation::getSourceObjectName).collect(Collectors.toList()));
        Assertions.assertTrue(saved.get(10L).stream()
                .allMatch(relation -> relation.getStale() == SeatunnelSyncRelation.STALE));
    }

    @Test
    public void testNeverExpandedAndConfigErrors() throws Exception {
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL"))
                .thenReturn(Arrays.asList(task(10L, 1L, KAFKA_PATTERN), task(11L, 1L, "source { Jdbc { url = ")));
        when(kafkaBrowser.list(any(), eq(""))).thenThrow(new IllegalStateException("Connection refused"));
        SeatunnelSyncRefreshResult result = service.refresh(admin, null);
        Assertions.assertEquals(1, result.getPartialCount());
        Assertions.assertEquals(1, result.getFailedCount());
        SeatunnelSyncRelation unexpanded = saved.get(10L).get(0);
        Assertions.assertEquals(SeatunnelSyncRelation.UNEXPANDED, unexpanded.getStale());
        Assertions.assertEquals("topic = orders_.*, pattern = true", unexpanded.getSourceObjectName());
        Assertions.assertEquals(SeatunnelSyncTask.FAILED, states.get(11L).getRefreshStatus());
        Assertions.assertTrue(states.get(11L).getMessage().contains("HOCON"), states.get(11L).getMessage());
        Assertions.assertTrue(saved.get(11L).isEmpty());
    }

    @Test
    public void testRefreshOfTheVisibleProjectsAndDeletedTasks() throws Exception {
        when(projectService.getAuthorizedProjectCodes(user)).thenReturn(Collections.singletonList(1L));
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL")).thenReturn(Arrays.asList(
                task(10L, 1L, KAFKA_PATTERN.replace("orders_.*\"\n pattern = true", "orders\"")),
                task(20L, 2L, KAFKA_PATTERN)));
        SeatunnelSyncTask deleted = SeatunnelSyncTask.builder().taskCode(30L).projectCode(1L).build();
        SeatunnelSyncTask otherProject = SeatunnelSyncTask.builder().taskCode(40L).projectCode(2L).build();
        when(syncTaskDao.queryAll()).thenReturn(Arrays.asList(deleted, otherProject));

        SeatunnelSyncRefreshResult result = service.refresh(user, null);
        Assertions.assertEquals(1, result.getTaskCount());
        Assertions.assertTrue(saved.containsKey(10L));
        Assertions.assertFalse(saved.containsKey(20L), "not a visible project");
        verify(kafkaBrowser, never()).list(any(), any());
        verify(relationDao).deleteByTaskCodes(Collections.singletonList(30L));
        verify(syncTaskDao).deleteByTaskCodes(Collections.singletonList(30L));
    }

    @Test
    public void testOneRefreshAtATime() throws Exception {
        when(taskDefinitionMapper.queryDefinitionsByTaskType("SEATUNNEL"))
                .thenReturn(Collections.singletonList(task(10L, 1L, KAFKA_PATTERN)));
        AtomicReference<ServiceException> second = new AtomicReference<>();
        when(kafkaBrowser.list(any(), eq(""))).thenAnswer(invocation -> {
            try {
                service.refresh(admin, null);
            } catch (ServiceException e) {
                second.set(e);
            }
            return topics("orders_a");
        });
        service.refresh(admin, null);
        Assertions.assertNotNull(second.get());
        Assertions.assertEquals(Status.SEATUNNEL_SYNC_REFRESHING.getCode(), second.get().getCode());
        // Released after the refresh
        service.refresh(admin, null);
    }

    @Test
    public void testTaskName() {
        Assertions.assertEquals("http_open_meteo_forecast_to_console", service.taskName(
                "source { Http { url = \"https://api.open-meteo.com/v1/forecast\" } }\nsink { Console {} }"));
        ServiceException error = Assertions.assertThrows(ServiceException.class, () -> service.taskName(""));
        Assertions.assertEquals(Status.SEATUNNEL_TASK_NAME_FAILED.getCode(), error.getCode());
    }
}
