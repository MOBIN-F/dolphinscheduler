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

package org.apache.dolphinscheduler.server.master.runner;

import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.DataType;
import org.apache.dolphinscheduler.plugin.task.api.enums.Direct;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;

import java.util.Collections;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class SeatunnelSavepointParamResolverTest {

    private static final String RESTORE = SeatunnelSavepointParamResolver.RESTORE_JOB_ID_PARAM;

    private static final String AVAILABLE = SeatunnelSavepointParamResolver.AVAILABLE_JOB_ID_PARAM;

    private static final String MISSING = SeatunnelSavepointParamResolver.RESTORE_MISSING_PARAM;

    private TaskInstanceDao taskInstanceDao;

    private SeatunnelSavepointParamResolver resolver;

    private final Map<String, Property> params =
            Collections.singletonMap("dt", new Property("dt", Direct.IN, DataType.VARCHAR, "2026-11-02"));

    @BeforeEach
    public void setUp() {
        taskInstanceDao = Mockito.mock(TaskInstanceDao.class);
        resolver = new SeatunnelSavepointParamResolver(taskInstanceDao);
    }

    @Test
    public void testRestoreWhenChecked() {
        savepoint(10, 7L);
        Map<String, Property> result = resolver.resolve(instance(20), workflow(true), params);
        Assertions.assertEquals("7", result.get(RESTORE).getValue());
        Assertions.assertEquals("2026-11-02", result.get("dt").getValue());
        Assertions.assertNull(result.get(AVAILABLE));
        Assertions.assertFalse(params.containsKey(RESTORE));
    }

    @Test
    public void testStartAsConfiguredWhenNotChecked() {
        savepoint(10, 7L);
        Map<String, Property> result = resolver.resolve(instance(20), workflow(false), params);
        Assertions.assertNull(result.get(RESTORE));
        Assertions.assertEquals("7", result.get(AVAILABLE).getValue());

        // an old workflow instance without the option
        WorkflowInstance old = new WorkflowInstance();
        old.setCommandParam("{\"commandType\":\"START_PROCESS\"}");
        Assertions.assertNull(resolver.resolve(instance(20), old, params).get(RESTORE));
    }

    @Test
    public void testNoSavepoint() {
        Mockito.when(taskInstanceDao.queryLastTaskInstanceByAppLinkPrefix(1001L, "seatunnel-savepoint:", 20))
                .thenReturn(null);
        Map<String, Property> result = resolver.resolve(instance(20), workflow(true), params);
        Assertions.assertNull(result.get(RESTORE));
        Assertions.assertEquals("true", result.get(MISSING).getValue());
        Assertions.assertSame(params, resolver.resolve(instance(20), workflow(false), params));
    }

    @Test
    public void testASavepointUsedUpByALaterRun() {
        savepoint(10, 7L);
        Mockito.when(taskInstanceDao.existsTaskInstanceByAppLinkAfter(1001L, "seatunnel-job:7", 10)).thenReturn(true);
        Map<String, Property> result = resolver.resolve(instance(20), workflow(true), params);
        Assertions.assertNull(result.get(RESTORE));
        Assertions.assertEquals("true", result.get(MISSING).getValue());
    }

    @Test
    public void testTheDatabaseFails() {
        Mockito.when(taskInstanceDao.queryLastTaskInstanceByAppLinkPrefix(Mockito.anyLong(), Mockito.anyString(),
                Mockito.any())).thenThrow(new IllegalStateException("db down"));
        Assertions.assertSame(params, resolver.resolve(instance(20), workflow(false), params));
        Assertions.assertEquals("true", resolver.resolve(instance(20), workflow(true), params).get(MISSING)
                .getValue());
    }

    @Test
    public void testOnlySeatunnelTasks() {
        TaskInstance shell = instance(20);
        shell.setTaskType("SHELL");
        Assertions.assertSame(params, resolver.resolve(shell, workflow(true), params));
        Mockito.verifyNoInteractions(taskInstanceDao);
    }

    @Test
    public void testSavepointJobId() {
        Assertions.assertEquals(7L, SeatunnelSavepointParamResolver.savepointJobId("seatunnel-savepoint:7"));
        Assertions.assertNull(SeatunnelSavepointParamResolver.savepointJobId("seatunnel-savepoint:"));
        Assertions.assertNull(SeatunnelSavepointParamResolver.savepointJobId("seatunnel-savepoint:x"));
        Assertions
                .assertNull(SeatunnelSavepointParamResolver.savepointJobId("seatunnel-savepoint:9999999999999999999"));
        Assertions.assertNull(SeatunnelSavepointParamResolver.savepointJobId("seatunnel-job:7"));
        Assertions.assertNull(SeatunnelSavepointParamResolver.savepointJobId(null));
    }

    private void savepoint(int taskInstanceId, long jobId) {
        TaskInstance taskInstance = instance(taskInstanceId);
        taskInstance.setAppLink("seatunnel-savepoint:" + jobId);
        Mockito.when(taskInstanceDao.queryLastTaskInstanceByAppLinkPrefix(1001L, "seatunnel-savepoint:", 20))
                .thenReturn(taskInstance);
    }

    private static WorkflowInstance workflow(boolean restore) {
        WorkflowInstance workflowInstance = new WorkflowInstance();
        workflowInstance.setCommandParam(
                "{\"commandType\":\"START_PROCESS\",\"seatunnelRestore\":" + restore + "}");
        return workflowInstance;
    }

    private static TaskInstance instance(int id) {
        TaskInstance taskInstance = new TaskInstance();
        taskInstance.setId(id);
        taskInstance.setName("kafka_orders_to_pg");
        taskInstance.setTaskCode(1001L);
        taskInstance.setTaskType("SEATUNNEL");
        return taskInstance;
    }
}
