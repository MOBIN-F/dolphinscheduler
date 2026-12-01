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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.dao.repository.WorkflowInstanceDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

public class SeatunnelJobLocatorTest {

    private final TaskInstanceDao taskInstanceDao = mock(TaskInstanceDao.class);

    private final WorkflowInstanceDao workflowInstanceDao = mock(WorkflowInstanceDao.class);

    private final ProjectDao projectDao = mock(ProjectDao.class);

    private final Map<Integer, TaskInstance> running = new HashMap<>();

    private SeatunnelJobLocator locator;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        when(taskInstanceDao.queryRunningTaskInstanceIds("SEATUNNEL"))
                .thenAnswer(invocation -> new ArrayList<>(running.keySet()));
        when(taskInstanceDao.queryByIds(any())).thenAnswer(invocation -> ((Collection<Integer>) invocation
                .getArgument(0)).stream().map(running::get).collect(Collectors.toList()));
        when(workflowInstanceDao.queryByIds(any())).thenAnswer(invocation -> ((Collection<Integer>) invocation
                .getArgument(0)).stream().map(id -> {
                    WorkflowInstance workflow = new WorkflowInstance();
                    workflow.setId(id);
                    workflow.setName("wf-" + id);
                    workflow.setWorkflowDefinitionCode(9000L + id);
                    workflow.setProjectCode(1L);
                    return workflow;
                }).collect(Collectors.toList()));
        Project project = new Project();
        project.setCode(1L);
        project.setName("etl");
        when(projectDao.queryByCodes(any())).thenReturn(Collections.singletonList(project));
        ObjectProvider<StorageOperator> storage = mock(ObjectProvider.class);
        locator = new SeatunnelJobLocator(taskInstanceDao, workflowInstanceDao, projectDao, storage);
    }

    private void run(int id, String name, String host, String config, String others) {
        Map<String, Object> params = new HashMap<>();
        params.put("useCustom", true);
        params.put("rawScript", config);
        if (others != null) {
            params.put("others", others);
        }
        TaskInstance instance = new TaskInstance();
        instance.setId(id);
        instance.setName(name);
        instance.setTaskCode(100L + id);
        instance.setHost(host);
        instance.setProjectCode(1L);
        instance.setWorkflowInstanceId(id * 10);
        instance.setTaskType("SEATUNNEL");
        instance.setTaskParams(JSONUtils.toJsonString(params));
        running.put(id, instance);
    }

    private static SeatunnelClusterDTO.Job job(String name) {
        SeatunnelClusterDTO.Job job = new SeatunnelClusterDTO.Job();
        job.setJobId(String.valueOf(name.hashCode()));
        job.setJobName(name);
        return job;
    }

    private static final String CONFIG = "env {\n  job.mode = \"STREAMING\"\n}\nsource { FakeSource {} }\n"
            + "sink { Console {} }";

    @Test
    public void testTheTaskInstanceOfTheJob() {
        run(1, "kafka_orders_pg", "10.28.54.235:1234", CONFIG, null);
        SeatunnelClusterDTO.Job job = job("kafka_orders_pg");
        SeatunnelClusterDTO.Job other = job("submitted by hand");
        locator.locate(Arrays.asList(job, other));

        Assertions.assertEquals(1, job.getTaskInstanceId());
        Assertions.assertEquals("kafka_orders_pg", job.getTaskName());
        Assertions.assertEquals(101L, job.getTaskCode());
        Assertions.assertEquals("10.28.54.235:1234", job.getWorkerHost());
        Assertions.assertEquals(10, job.getWorkflowInstanceId());
        Assertions.assertEquals("wf-10", job.getWorkflowInstanceName());
        Assertions.assertEquals(9010L, job.getWorkflowDefinitionCode());
        Assertions.assertEquals(1L, job.getProjectCode());
        Assertions.assertEquals("etl", job.getProjectName());
        Assertions.assertEquals(0, job.getStaleInstances());
        // a job of another client
        Assertions.assertNull(other.getTaskInstanceId());
        Assertions.assertNull(other.getWorkerHost());
    }

    @Test
    public void testTheNameOfTheJob() {
        // job.name of the config, the -n option before it
        run(1, "task_a", "w1:1234", "env {\n  job.name = \"orders_sync\"\n  job.mode = STREAMING\n}", null);
        run(2, "task_b", "w2:1234", "env {\n  job.name = \"ignored\"\n}", "-n custom_name");
        SeatunnelClusterDTO.Job byConfig = job("orders_sync");
        SeatunnelClusterDTO.Job byOption = job("custom_name");
        SeatunnelClusterDTO.Job byTask = job("task_a");
        locator.locate(Arrays.asList(byConfig, byOption, byTask));
        Assertions.assertEquals("w1:1234", byConfig.getWorkerHost());
        Assertions.assertEquals("w2:1234", byOption.getWorkerHost());
        Assertions.assertNull(byTask.getTaskInstanceId(), "the job is named after job.name, not after the task");

        Assertions.assertEquals("x", SeatunnelJobLocator.jobName("{\"env\":{\"job.name\":\"x\"}}", null, "t"));
        Assertions.assertEquals("t", SeatunnelJobLocator.jobName(CONFIG, "--async", "t"));
        Assertions.assertEquals("a b", SeatunnelJobLocator.jobName(null, "--name 'a b'", "t"));
    }

    @Test
    public void testAnInstanceLeftRunning() {
        // the instance of a worker that died was not updated, the job runs for the latest instance
        run(1, "orders", "old:1234", CONFIG, null);
        run(7, "orders", "new:1234", CONFIG, null);
        SeatunnelClusterDTO.Job job = job("orders");
        locator.locate(Collections.singletonList(job));
        Assertions.assertEquals(7, job.getTaskInstanceId());
        Assertions.assertEquals("new:1234", job.getWorkerHost());
        Assertions.assertEquals(1, job.getStaleInstances());
    }

    @Test
    public void testNothingRunning() {
        SeatunnelClusterDTO.Job job = job("orders");
        locator.locate(Collections.singletonList(job));
        Assertions.assertNull(job.getTaskInstanceId());
        locator.locate(Collections.emptyList());
        verify(taskInstanceDao, never()).queryByIds(any());
    }

    @Test
    public void testTheConfigIsReadOncePerInstance() {
        run(1, "orders", "w1:1234", CONFIG, null);
        locator.locate(Collections.singletonList(job("orders")));
        // the task parameters of a running instance do not change: its job name is kept
        running.get(1).setTaskParams("{}");
        running.get(1).setName("renamed");
        SeatunnelClusterDTO.Job job = job("orders");
        locator.locate(Collections.singletonList(job));
        Assertions.assertEquals(1, job.getTaskInstanceId());
    }
}
