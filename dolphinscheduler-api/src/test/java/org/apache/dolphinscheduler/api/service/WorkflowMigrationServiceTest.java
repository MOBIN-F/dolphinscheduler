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

package org.apache.dolphinscheduler.api.service;

import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.TASK_DEFINITION_MOVE;
import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_CREATE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationReport;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.impl.WorkflowMigrationReconciler;
import org.apache.dolphinscheduler.api.service.impl.WorkflowMigrationServiceImpl;
import org.apache.dolphinscheduler.common.enums.ReleaseState;
import org.apache.dolphinscheduler.common.enums.WorkflowExecutionStatus;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.ProjectParameter;
import org.apache.dolphinscheduler.dao.entity.Schedule;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.TaskDefinitionLog;
import org.apache.dolphinscheduler.dao.entity.TaskGroup;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowDefinition;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.mapper.ProjectParameterMapper;
import org.apache.dolphinscheduler.dao.mapper.ScheduleMapper;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionLogMapper;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.TaskGroupMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowMigrationMapper;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.scheduler.api.SchedulerApi;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class WorkflowMigrationServiceTest {

    private static final long A = 100L;
    private static final long B = 200L;
    private static final long OTHER = 300L;
    private static final long WORKFLOW = 1000L;
    private static final long TASK = 11L;

    @InjectMocks
    private WorkflowMigrationServiceImpl service;

    @Mock
    private ProjectService projectService;
    @Mock
    private ProjectDao projectDao;
    @Mock
    private WorkflowDefinitionMapper workflowDefinitionMapper;
    @Mock
    private TaskDefinitionMapper taskDefinitionMapper;
    @Mock
    private TaskDefinitionLogMapper taskDefinitionLogMapper;
    @Mock
    private ScheduleMapper scheduleMapper;
    @Mock
    private ProjectParameterMapper projectParameterMapper;
    @Mock
    private TaskGroupMapper taskGroupMapper;
    @Mock
    private WorkflowMigrationMapper migrationMapper;
    @Mock
    private SchedulerApi schedulerApi;
    @Mock
    private TransactionTemplate transactionTemplate;
    @Mock
    private WorkflowMigrationReconciler reconciler;

    private final User user = new User();
    private final Project projectA = project(1, A, "A");
    private final Project projectB = project(2, B, "B");

    private static Project project(int id, long code, String name) {
        Project project = new Project();
        project.setId(id);
        project.setCode(code);
        project.setName(name);
        return project;
    }

    private static String dependent(long projectCode, long definitionCode) {
        return "{\"dependence\":{\"relation\":\"AND\",\"dependTaskList\":[{\"relation\":\"AND\",\"dependItemList\":"
                + "[{\"projectCode\":" + projectCode + ",\"definitionCode\":" + definitionCode
                + ",\"depTaskCode\":0,\"cycle\":\"day\",\"dateValue\":\"today\"}]}]}}";
    }

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        user.setId(1);
        when(projectDao.queryByCode(A)).thenReturn(projectA);
        when(projectDao.queryByCode(B)).thenReturn(projectB);
        when(projectDao.queryByCode(OTHER)).thenReturn(project(3, OTHER, "other"));
        when(transactionTemplate.execute(any()))
                .thenAnswer(invocation -> ((TransactionCallback<Object>) invocation.getArgument(0))
                        .doInTransaction(null));

        WorkflowDefinition workflow = new WorkflowDefinition();
        workflow.setCode(WORKFLOW);
        workflow.setName("orders_sync");
        workflow.setProjectCode(A);
        workflow.setReleaseState(ReleaseState.ONLINE);
        workflow.setGlobalParams("[{\"prop\":\"dt\",\"value\":\"${biz_date}\"}]");
        when(workflowDefinitionMapper.queryByCodes(any())).thenReturn(List.of(workflow));
        Schedule schedule = new Schedule();
        schedule.setId(7);
        schedule.setReleaseState(ReleaseState.ONLINE);
        schedule.setCrontab("0 0 0 1 1 ? 2099");
        when(scheduleMapper.queryByWorkflowDefinitionCode(WORKFLOW)).thenReturn(schedule);
        when(migrationMapper.queryTaskCodesOfWorkflows(any())).thenReturn(List.of(TASK));
        when(migrationMapper.countEndedInstancesInOtherProject(any(), eq(B), any())).thenReturn(3);
        WorkflowInstance running = new WorkflowInstance();
        running.setId(9);
        running.setName("orders_sync-1");
        running.setState(WorkflowExecutionStatus.RUNNING_EXECUTION);
        running.setWorkflowDefinitionCode(WORKFLOW);
        when(migrationMapper.queryRunningInstancesInOtherProject(any(), eq(B), any())).thenReturn(List.of(running));

        TaskDefinition task = new TaskDefinition();
        task.setCode(TASK);
        task.setName("sync");
        task.setProjectCode(A);
        task.setTaskGroupId(5);
        task.setTaskParams("{\"rawScript\":\"select * from t where dt = '${dt}' and region = '${region}'\"}");
        when(taskDefinitionMapper.queryByCodeList(any())).thenReturn(List.of(task));
        TaskGroup group = new TaskGroup();
        group.setId(5);
        group.setName("kafka");
        group.setProjectCode(A);
        when(taskGroupMapper.selectBatchIds(any())).thenReturn(List.of(group));

        when(projectParameterMapper.queryByProjectCode(A)).thenReturn(List.of(parameter(A, "biz_date", "2026"),
                parameter(A, "region", "us"), parameter(A, "unused", "x")));
        when(projectParameterMapper.queryByProjectCode(B)).thenReturn(List.of(parameter(B, "region", "eu")));

        // a DEPENDENT task of another project depending on the workflow
        TaskDefinition downstream = new TaskDefinition();
        downstream.setId(50);
        downstream.setCode(51L);
        downstream.setName("wait_orders");
        downstream.setProjectCode(OTHER);
        downstream.setTaskParams(dependent(A, WORKFLOW));
        TaskDefinition unrelated = new TaskDefinition();
        unrelated.setId(60);
        unrelated.setTaskParams(dependent(A, 4242L));
        when(taskDefinitionMapper.queryDefinitionsByTaskType("DEPENDENT")).thenReturn(List.of(downstream, unrelated));
        TaskDefinitionLog downstreamLog = new TaskDefinitionLog();
        downstreamLog.setId(70);
        downstreamLog.setTaskParams(dependent(A, WORKFLOW));
        when(taskDefinitionLogMapper.selectList(any())).thenReturn(List.of(downstreamLog));
    }

    private static ProjectParameter parameter(long project, String name, String value) {
        ProjectParameter parameter = new ProjectParameter();
        parameter.setProjectCode(project);
        parameter.setParamName(name);
        parameter.setParamValue(value);
        parameter.setParamDataType("VARCHAR");
        return parameter;
    }

    @Test
    public void testCheck() {
        WorkflowMigrationReport report = service.check(user, A, List.of(WORKFLOW), B);
        verify(projectService).checkProjectAndAuthThrowException(user, projectA, TASK_DEFINITION_MOVE);
        verify(projectService).checkProjectAndAuthThrowException(user, projectB, WORKFLOW_CREATE);
        Assertions.assertTrue(report.isMigratable(), report.getBlockers().toString());
        Assertions.assertEquals("orders_sync", report.getWorkflows().get(0).getName());
        Assertions.assertTrue(report.getWorkflows().get(0).isScheduleOnline());
        Assertions.assertEquals(1, report.getTaskCount());
        Assertions.assertEquals(3, report.getEndedInstanceCount());
        Assertions.assertEquals(9, report.getRunningInstances().get(0).getId());
        // the parameters the workflow and its tasks use
        Assertions.assertEquals(List.of("biz_date"), report.getMissingParameters().stream()
                .map(WorkflowMigrationReport.ParameterItem::getName).collect(java.util.stream.Collectors.toList()));
        Assertions.assertEquals("eu", report.getDifferentParameters().get(0).getTargetValue());
        Assertions.assertEquals("kafka", report.getSourceTaskGroups().get(0).getTaskGroupName());
        Assertions.assertEquals(1, report.getDependents().size());
        Assertions.assertEquals("other", report.getDependents().get(0).getProjectName());
        Assertions.assertEquals("wait_orders", report.getDependents().get(0).getTaskName());
        // nothing is changed
        verify(migrationMapper, never()).moveWorkflowDefinitions(any(), anyLong(), anyLong());
        verify(migrationMapper, never()).updateTaskDefinitionParams(anyInt(), anyString());
    }

    @Test
    public void testBlockers() {
        // a workflow of another project, a name of the target project, the same project
        Assertions.assertEquals("NOT_IN_SOURCE_PROJECT",
                service.check(user, A, List.of(WORKFLOW, 77L), B).getBlockers().get(0).getType());
        when(workflowDefinitionMapper.queryByDefineName(B, "orders_sync")).thenReturn(new WorkflowDefinition());
        Assertions.assertEquals("NAME_EXISTS", service.check(user, A, List.of(WORKFLOW), B).getBlockers().get(0)
                .getType());
        Assertions.assertEquals("SAME_PROJECT", service.check(user, A, List.of(WORKFLOW), A).getBlockers().get(0)
                .getType());
        Assertions.assertEquals("EMPTY", service.check(user, A, List.of(), B).getBlockers().get(0).getType());
        // blocked: nothing moves
        ServiceException exception = Assertions.assertThrows(ServiceException.class,
                () -> service.migrate(user, A, List.of(WORKFLOW), B, true));
        Assertions.assertEquals(Status.WORKFLOW_MIGRATION_BLOCKED.getCode(), exception.getCode());
        verify(migrationMapper, never()).moveWorkflowDefinitions(any(), anyLong(), anyLong());
        verify(schedulerApi, never()).insertOrUpdateScheduleTask(anyInt(), any());
    }

    @Test
    public void testNoAccess() {
        doThrow(new ServiceException(Status.USER_NO_OPERATION_PROJECT_PERM)).when(projectService)
                .checkProjectAndAuthThrowException(user, projectB, WORKFLOW_CREATE);
        Assertions.assertThrows(ServiceException.class, () -> service.check(user, A, List.of(WORKFLOW), B));
    }

    @Test
    public void testMigrate() {
        when(migrationMapper.moveEndedWorkflowInstances(any(), eq(B), any())).thenReturn(3);
        WorkflowMigrationResult result = service.migrate(user, A, List.of(WORKFLOW), B, true);

        List<Long> codes = List.of(WORKFLOW);
        List<Long> tasks = List.of(TASK);
        verify(migrationMapper).lockWorkflowDefinitions(codes);
        verify(migrationMapper).moveWorkflowDefinitions(codes, A, B);
        verify(migrationMapper).moveWorkflowDefinitionLogs(codes, A, B);
        verify(migrationMapper).moveWorkflowTaskRelations(codes, A, B);
        verify(migrationMapper).moveWorkflowTaskRelationLogs(codes, A, B);
        verify(migrationMapper).moveLineage(codes, A, B);
        verify(migrationMapper).moveTaskDefinitions(tasks, A, B);
        verify(migrationMapper).moveTaskDefinitionLogs(tasks, A, B);
        verify(migrationMapper).moveAiConversations(tasks, A, B);
        verify(migrationMapper).moveSeatunnelSyncTasks(tasks, A, B);
        verify(migrationMapper).moveSeatunnelSyncRelations(tasks, A, B);
        verify(migrationMapper).moveEndedWorkflowInstances(eq(codes), eq(B), anyCollection());
        verify(migrationMapper).moveTaskInstances(codes, B);
        verify(migrationMapper).moveAlerts(codes, B);
        // the dependency of the downstream task, in its definition and its versions; not the unrelated one
        verify(migrationMapper).updateTaskDefinitionParams(eq(50),
                argThat(params -> params.contains("\"projectCode\":" + B)));
        verify(migrationMapper, never()).updateTaskDefinitionParams(eq(60), anyString());
        verify(migrationMapper).updateTaskDefinitionLogParams(eq(70),
                argThat(params -> params.contains("\"projectCode\":" + B)));
        // the missing parameter is copied, the different one is not changed
        verify(projectParameterMapper).insert(argThat((ProjectParameter parameter) -> parameter.getProjectCode() == B
                && parameter.getParamName().equals("biz_date") && parameter.getParamValue().equals("2026")));
        // the schedule: registered under B, then removed from A
        InOrder order = inOrder(schedulerApi);
        order.verify(schedulerApi).insertOrUpdateScheduleTask(eq(2), argThat(schedule -> schedule.getId() == 7));
        order.verify(schedulerApi).deleteScheduleTask(1, 7);
        // the running instance stays in A, then moves when it ends
        verify(reconciler).watch(Set.of(WORKFLOW));

        Assertions.assertEquals(1, result.getWorkflowCount());
        Assertions.assertEquals(1, result.getTaskCount());
        Assertions.assertEquals(3, result.getEndedInstanceCount());
        Assertions.assertEquals(1, result.getRunningInstances().size());
        Assertions.assertEquals(1, result.getDependentCount());
        Assertions.assertEquals(List.of("biz_date"), result.getCopiedParameters());
        Assertions.assertEquals(1, result.getRescheduledCount());
        Assertions.assertEquals(List.of(), result.getScheduleErrors());
    }

    @Test
    public void testScheduleErrorDoesNotUndoTheMove() {
        doThrow(new RuntimeException("quartz down")).when(schedulerApi).insertOrUpdateScheduleTask(anyInt(), any());
        WorkflowMigrationResult result = service.migrate(user, A, List.of(WORKFLOW), B, false);
        Assertions.assertEquals(0, result.getRescheduledCount());
        Assertions.assertTrue(result.getScheduleErrors().get(0).contains("quartz down"));
        verify(migrationMapper).moveWorkflowDefinitions(List.of(WORKFLOW), A, B);
        verify(projectParameterMapper, never()).insert(any(ProjectParameter.class));
        // the old job is kept: the schedule still fires until it is put offline and online
        verify(schedulerApi, never()).deleteScheduleTask(anyInt(), anyInt());
    }

    @Test
    public void testRewriteDependentParams() {
        List<Long> depended = new ArrayList<>();
        String rewritten =
                WorkflowMigrationServiceImpl.rewriteDependentParams(dependent(A, WORKFLOW), Set.of(WORKFLOW), A, B,
                        depended);
        Assertions.assertTrue(rewritten.contains("\"projectCode\":" + B), rewritten);
        Assertions.assertTrue(rewritten.contains("\"cycle\":\"day\""), rewritten);
        Assertions.assertEquals(List.of(WORKFLOW), depended);
        // another workflow, another project, not a dependent task
        Assertions.assertNull(
                WorkflowMigrationServiceImpl.rewriteDependentParams(dependent(A, 1L), Set.of(WORKFLOW), A, B,
                        new ArrayList<>()));
        Assertions.assertNull(
                WorkflowMigrationServiceImpl.rewriteDependentParams(dependent(OTHER, WORKFLOW), Set.of(WORKFLOW),
                        A, B, new ArrayList<>()));
        Assertions.assertNull(WorkflowMigrationServiceImpl.rewriteDependentParams("{\"rawScript\":\"echo\"}",
                Set.of(WORKFLOW), A, B, new ArrayList<>()));
        Assertions.assertNull(WorkflowMigrationServiceImpl.rewriteDependentParams("not json", Set.of(WORKFLOW), A, B,
                new ArrayList<>()));
    }
}
