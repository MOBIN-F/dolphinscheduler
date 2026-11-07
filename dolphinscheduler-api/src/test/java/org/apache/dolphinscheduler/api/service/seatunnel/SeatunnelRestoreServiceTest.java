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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.api.enums.ExecuteType;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ExecutorService;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.enums.WorkflowExecutionStatus;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSavepointBatch;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSavepointBatchDao;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.dao.repository.WorkflowInstanceDao;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class SeatunnelRestoreServiceTest {

    private SeatunnelSavepointBatchDao batchDao;

    private TaskInstanceDao taskInstanceDao;

    private WorkflowInstanceDao workflowInstanceDao;

    private ExecutorService executorService;

    private SeatunnelRestoreServiceImpl service;

    @BeforeEach
    public void setUp() {
        batchDao = Mockito.mock(SeatunnelSavepointBatchDao.class);
        taskInstanceDao = Mockito.mock(TaskInstanceDao.class);
        workflowInstanceDao = Mockito.mock(WorkflowInstanceDao.class);
        ProjectDao projectDao = Mockito.mock(ProjectDao.class);
        executorService = Mockito.mock(ExecutorService.class);
        Project project = new Project();
        project.setName("streams");
        Mockito.when(projectDao.queryByCode(1L)).thenReturn(project);
        service = new SeatunnelRestoreServiceImpl(batchDao, taskInstanceDao, workflowInstanceDao, projectDao,
                executorService);
    }

    @Test
    public void testTheStatusOfEachJob() {
        batch("[{\"jobId\":\"1\",\"jobName\":\"orders\"},{\"jobId\":\"2\"},{\"jobId\":\"3\"},{\"jobId\":\"4\"},"
                + "{\"jobId\":\"5\"}]", "[10,11,12,13]");
        Mockito.when(taskInstanceDao.queryByIds(Arrays.asList(10, 11, 12, 13))).thenReturn(Arrays.asList(
                task(10, 100, "seatunnel-savepoint:1"), task(11, 101, "seatunnel-savepoint:2"),
                task(12, 102, "seatunnel-savepoint:3"), task(13, 103, "seatunnel-savepoint:4")));
        workflow(100, WorkflowExecutionStatus.STOP);
        workflow(101, WorkflowExecutionStatus.STOP);
        workflow(102, WorkflowExecutionStatus.STOP);
        workflow(103, WorkflowExecutionStatus.RUNNING_EXECUTION);
        Mockito.when(taskInstanceDao.existsTaskInstanceByAppLinkAfter(1011L, "seatunnel-job:2", 11)).thenReturn(true);
        Mockito.when(taskInstanceDao.existsActiveTaskInstanceAfter(1012L, 12)).thenReturn(true);

        Map<String, SeatunnelRestoreCandidates.Item> items = byJob(service.candidates(admin()));
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.RESTORABLE, items.get("1").getStatus());
        Assertions.assertEquals(100, items.get("1").getWorkflowInstanceId());
        Assertions.assertEquals("orders", items.get("1").getJobName());
        Assertions.assertEquals("streams", items.get("1").getProjectName());
        Assertions.assertEquals("STOP", items.get("1").getWorkflowInstanceState());
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.USED, items.get("2").getStatus());
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.RUNNING, items.get("3").getStatus());
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.NOT_STOPPED, items.get("4").getStatus());
        // no DolphinScheduler task stopped with it, none of them runs any more
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.NOT_DS_JOB, items.get("5").getStatus());
    }

    @Test
    public void testATaskThatDidNotStopYet() {
        batch("[{\"jobId\":\"1\"}]", "[10]");
        TaskInstance running = task(10, 100, null);
        running.setState(TaskExecutionStatus.RUNNING_EXECUTION);
        Mockito.when(taskInstanceDao.queryByIds(Collections.singletonList(10)))
                .thenReturn(Collections.singletonList(running));
        Assertions.assertEquals(SeatunnelRestoreCandidates.Status.SAVEPOINT_PENDING,
                service.candidates(admin()).getItems().get(0).getStatus());
    }

    @Test
    public void testNoBatch() {
        Mockito.when(batchDao.queryLast()).thenReturn(Optional.empty());
        SeatunnelRestoreCandidates candidates = service.candidates(admin());
        Assertions.assertNull(candidates.getBatchId());
        Assertions.assertTrue(candidates.getItems().isEmpty());

        Mockito.when(batchDao.queryLast()).thenThrow(new IllegalStateException("Table not found"));
        ServiceException e = Assertions.assertThrows(ServiceException.class, () -> service.candidates(admin()));
        Assertions.assertEquals(Status.SEATUNNEL_SAVEPOINT_BATCH_TABLE_MISSING.getCode(), e.getCode());
    }

    @Test
    public void testOnlyTheAdministrator() {
        User user = admin();
        user.setUserType(UserType.GENERAL_USER);
        ServiceException e = Assertions.assertThrows(ServiceException.class, () -> service.candidates(user));
        Assertions.assertEquals(Status.SEATUNNEL_SAVEPOINT_NOT_AUTHORIZED.getCode(), e.getCode());
        Assertions.assertThrows(ServiceException.class, () -> service.restore(user, Collections.singletonList(100)));
        Mockito.verifyNoInteractions(executorService);
    }

    @Test
    public void testRestoreOnlyTheRestorableWorkflowInstances() {
        batch("[{\"jobId\":\"1\"},{\"jobId\":\"4\"},{\"jobId\":\"6\"}]", "[10,13,16]");
        Mockito.when(taskInstanceDao.queryByIds(Arrays.asList(10, 13, 16))).thenReturn(Arrays.asList(
                task(10, 100, "seatunnel-savepoint:1"), task(13, 103, "seatunnel-savepoint:4"),
                task(16, 106, "seatunnel-savepoint:6")));
        workflow(100, WorkflowExecutionStatus.STOP);
        workflow(103, WorkflowExecutionStatus.RUNNING_EXECUTION);
        workflow(106, WorkflowExecutionStatus.STOP);
        Mockito.doThrow(new ServiceException("no master server available")).when(executorService)
                .controlWorkflowInstance(any(), eq(106), any(), Mockito.anyBoolean());

        List<SeatunnelRestoreResult> results = service.restore(admin(), Arrays.asList(100, 103, 106, 999, 100));
        Assertions.assertEquals(4, results.size());
        Assertions.assertTrue(results.get(0).isSuccess());
        Assertions.assertEquals("workflow-100", results.get(0).getWorkflowInstanceName());
        Assertions.assertFalse(results.get(1).isSuccess());
        Assertions.assertTrue(results.get(1).getMessage().contains("NOT_STOPPED"), results.get(1).getMessage());
        Assertions.assertFalse(results.get(2).isSuccess());
        Assertions.assertTrue(results.get(2).getMessage().contains("no master server available"));
        Assertions.assertFalse(results.get(3).isSuccess());

        Mockito.verify(executorService).controlWorkflowInstance(any(User.class), eq(100),
                eq(ExecuteType.RECOVER_SUSPENDED_PROCESS), eq(true));
        Mockito.verify(executorService, Mockito.never()).controlWorkflowInstance(any(User.class), eq(103), any(),
                Mockito.anyBoolean());
    }

    @Test
    public void testRecordTheTriggeredJobs() {
        service.recordBatch(admin(), Arrays.asList(10, 11), Arrays.asList(
                new SeatunnelSavepointResult("1", "orders", true, "savepoint done"),
                new SeatunnelSavepointResult("2", "users", false, "HTTP 400")));
        ArgumentCaptor<SeatunnelSavepointBatch> captor = ArgumentCaptor.forClass(SeatunnelSavepointBatch.class);
        Mockito.verify(batchDao).insert(captor.capture());
        Assertions.assertEquals("[{\"jobId\":\"1\",\"jobName\":\"orders\"}]", captor.getValue().getJobs());
        Assertions.assertEquals("[10,11]", captor.getValue().getTaskInstanceIds());
        Assertions.assertEquals("admin", captor.getValue().getOperatorName());

        // the table is not created: the stop goes on
        Mockito.when(batchDao.insert(any())).thenThrow(new IllegalStateException("Table not found"));
        Assertions.assertDoesNotThrow(() -> service.recordBatch(admin(), Collections.emptyList(),
                Collections.emptyList()));
        Mockito.when(taskInstanceDao.queryRunningTaskInstanceIds("SEATUNNEL")).thenThrow(new IllegalStateException());
        Assertions.assertTrue(service.runningSeatunnelTaskInstances().isEmpty());
    }

    private void batch(String jobs, String taskInstanceIds) {
        Mockito.when(batchDao.queryLast()).thenReturn(Optional.of(SeatunnelSavepointBatch.builder().id(1)
                .operatorName("admin").createTime(new Date()).jobs(jobs).taskInstanceIds(taskInstanceIds).build()));
        Mockito.when(taskInstanceDao.existsTaskInstanceByAppLinkAfter(anyLong(), Mockito.anyString(), anyInt()))
                .thenReturn(false);
    }

    private void workflow(int id, WorkflowExecutionStatus state) {
        WorkflowInstance workflowInstance = new WorkflowInstance();
        workflowInstance.setId(id);
        workflowInstance.setName("workflow-" + id);
        workflowInstance.setState(state);
        workflowInstance.setProjectCode(1L);
        Mockito.when(workflowInstanceDao.queryById(id)).thenReturn(workflowInstance);
    }

    private static TaskInstance task(int id, int workflowInstanceId, String appLink) {
        TaskInstance taskInstance = new TaskInstance();
        taskInstance.setId(id);
        taskInstance.setName("task-" + id);
        taskInstance.setTaskCode(1000L + id);
        taskInstance.setTaskType("SEATUNNEL");
        taskInstance.setWorkflowInstanceId(workflowInstanceId);
        taskInstance.setAppLink(appLink);
        taskInstance.setState(TaskExecutionStatus.KILL);
        taskInstance.setEndTime(new Date());
        return taskInstance;
    }

    private static User admin() {
        User user = new User();
        user.setId(1);
        user.setUserName("admin");
        user.setUserType(UserType.ADMIN_USER);
        return user;
    }

    private static Map<String, SeatunnelRestoreCandidates.Item> byJob(SeatunnelRestoreCandidates candidates) {
        return candidates.getItems().stream()
                .collect(Collectors.toMap(SeatunnelRestoreCandidates.Item::getJobId, Function.identity()));
    }
}
