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

package org.apache.dolphinscheduler.alert.service;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.alert.config.AlertConfig;
import org.apache.dolphinscheduler.alert.plugin.AlertPluginManager;
import org.apache.dolphinscheduler.common.enums.AlertType;
import org.apache.dolphinscheduler.dao.AlertDao;
import org.apache.dolphinscheduler.dao.entity.Alert;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.util.Arrays;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

public class AlertSenderFailedTasksTest {

    private static TaskInstance task(int id, String name, TaskExecutionStatus state) {
        TaskInstance task = new TaskInstance();
        task.setId(id);
        task.setName(name);
        task.setTaskType("SEATUNNEL");
        task.setState(state);
        return task;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailedTasksOfAFailedWorkflow() {
        TaskInstanceDao dao = mock(TaskInstanceDao.class);
        when(dao.queryValidTaskListByWorkflowInstanceId(85)).thenReturn(Arrays.asList(
                task(1, "ok", TaskExecutionStatus.SUCCESS), task(2, "kafka_to_pg", TaskExecutionStatus.FAILURE),
                task(3, "killed", TaskExecutionStatus.KILL)));
        ObjectProvider<TaskInstanceDao> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(dao);
        AlertConfig config = mock(AlertConfig.class);
        when(config.getWaitTimeout()).thenReturn(5000);
        AlertSender sender = new AlertSender(mock(AlertDao.class), mock(AlertPluginManager.class), config, provider);

        Alert alert = new Alert();
        alert.setAlertType(AlertType.WORKFLOW_INSTANCE_FAILURE);
        alert.setContent("[{\"workflowInstanceId\":85,\"workflowInstanceName\":\"wf-20261025220409934\"}]");
        String content = sender.withFailedTasks(alert);
        Assertions.assertTrue(content.contains("\"failedTasks\":[{\"taskInstanceId\":2,\"taskName\":\"kafka_to_pg\""),
                content);
        Assertions.assertTrue(content.contains("\"taskName\":\"killed\""), content);
        Assertions.assertFalse(content.contains("\"taskName\":\"ok\""), content);

        // the other alerts, and a content that is not a workflow alert, are kept
        alert.setAlertType(AlertType.TASK_FAILURE);
        Assertions.assertEquals(alert.getContent(), sender.withFailedTasks(alert));
        alert.setAlertType(AlertType.WORKFLOW_INSTANCE_FAILURE);
        alert.setContent("not json");
        Assertions.assertEquals("not json", sender.withFailedTasks(alert));
    }
}
