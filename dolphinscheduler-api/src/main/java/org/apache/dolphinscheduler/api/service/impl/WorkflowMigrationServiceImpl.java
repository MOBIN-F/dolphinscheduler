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

package org.apache.dolphinscheduler.api.service.impl;

import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.TASK_DEFINITION_MOVE;
import static org.apache.dolphinscheduler.api.constants.ApiFuncIdentificationConstant.WORKFLOW_CREATE;

import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationReport;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowMigrationResult;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.api.service.WorkflowMigrationService;
import org.apache.dolphinscheduler.common.enums.ReleaseState;
import org.apache.dolphinscheduler.common.enums.WorkflowExecutionStatus;
import org.apache.dolphinscheduler.common.utils.CodeGenerateUtils;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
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
import org.apache.dolphinscheduler.service.cron.CronUtils;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.cronutils.model.time.ExecutionTime;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

@Service
@Slf4j
public class WorkflowMigrationServiceImpl implements WorkflowMigrationService {

    static final String DEPENDENT = "DEPENDENT";
    /** ${name} in the parameters and the scripts of the tasks */
    private static final Pattern PARAMETER_REFERENCE = Pattern.compile("\\$\\{\\s*([^}\\s]+)\\s*}");
    /** A schedule firing in this time is registered again after the fire, not twice or never */
    static final long FIRE_GUARD_MILLIS = 5_000L;

    static final List<Integer> ENDED_STATES = Arrays.stream(WorkflowExecutionStatus.values())
            .filter(WorkflowExecutionStatus::isFinalState).map(WorkflowExecutionStatus::getCode)
            .collect(Collectors.toList());

    @Autowired
    private ProjectService projectService;
    @Autowired
    private ProjectDao projectDao;
    @Autowired
    private WorkflowDefinitionMapper workflowDefinitionMapper;
    @Autowired
    private TaskDefinitionMapper taskDefinitionMapper;
    @Autowired
    private TaskDefinitionLogMapper taskDefinitionLogMapper;
    @Autowired
    private ScheduleMapper scheduleMapper;
    @Autowired
    private ProjectParameterMapper projectParameterMapper;
    @Autowired
    private TaskGroupMapper taskGroupMapper;
    @Autowired
    private WorkflowMigrationMapper migrationMapper;
    @Autowired
    private SchedulerApi schedulerApi;
    @Autowired
    private TransactionTemplate transactionTemplate;
    @Autowired
    private WorkflowMigrationReconciler reconciler;

    @Override
    public WorkflowMigrationReport check(User loginUser, long projectCode, List<Long> workflowCodes,
                                         long targetProjectCode) {
        Projects projects = checkAccess(loginUser, projectCode, targetProjectCode);
        return report(projects, workflowCodes);
    }

    @Override
    public WorkflowMigrationResult migrate(User loginUser, long projectCode, List<Long> workflowCodes,
                                           long targetProjectCode, boolean copyProjectParameters) {
        Projects projects = checkAccess(loginUser, projectCode, targetProjectCode);
        WorkflowMigrationResult result = transactionTemplate.execute(status -> {
            // the workflows are not edited or released while they move, the check sees what is moved
            migrationMapper.lockWorkflowDefinitions(distinct(workflowCodes));
            WorkflowMigrationReport report = report(projects, workflowCodes);
            if (!report.isMigratable()) {
                throw new ServiceException(Status.WORKFLOW_MIGRATION_BLOCKED, report.getBlockers().stream()
                        .map(blocker -> blocker.getType() + ": " + blocker.getDetail())
                        .collect(Collectors.joining("; ")));
            }
            return move(loginUser, projects, report, copyProjectParameters);
        });
        // The schedules once the move is committed: their job is registered under the project
        for (WorkflowMigrationReport.WorkflowItem workflow : schedulesOnline(result, workflowCodes)) {
            reschedule(projects, workflow, result);
        }
        if (!result.getRunningInstances().isEmpty()) {
            reconciler.watch(result.getRunningInstances().stream()
                    .map(WorkflowMigrationReport.InstanceItem::getWorkflowCode).collect(Collectors.toSet()));
        }
        log.info("Moved the workflows {} from the project {} to {}: {}", workflowCodes, projectCode,
                targetProjectCode, result);
        return result;
    }

    /** The source and the target project of a move */
    static final class Projects {

        final Project source;
        final Project target;

        Projects(Project source, Project target) {
            this.source = source;
            this.target = target;
        }
    }

    private Projects checkAccess(User loginUser, long projectCode, long targetProjectCode) {
        Project source = projectDao.queryByCode(projectCode);
        projectService.checkProjectAndAuthThrowException(loginUser, source, TASK_DEFINITION_MOVE);
        Project target = projectDao.queryByCode(targetProjectCode);
        projectService.checkProjectAndAuthThrowException(loginUser, target, WORKFLOW_CREATE);
        return new Projects(source, target);
    }

    private static List<Long> distinct(Collection<Long> codes) {
        return codes == null ? new ArrayList<>() : new ArrayList<>(new LinkedHashSet<>(codes));
    }

    WorkflowMigrationReport report(Projects projects, List<Long> workflowCodes) {
        long from = projects.source.getCode();
        long to = projects.target.getCode();
        WorkflowMigrationReport report = new WorkflowMigrationReport();
        report.setSourceProjectCode(from);
        report.setSourceProjectName(projects.source.getName());
        report.setTargetProjectCode(to);
        report.setTargetProjectName(projects.target.getName());
        List<Long> codes = distinct(workflowCodes);
        if (codes.isEmpty()) {
            report.getBlockers().add(new WorkflowMigrationReport.Blocker("EMPTY", "no workflow is selected"));
            return report;
        }
        if (from == to) {
            report.getBlockers().add(new WorkflowMigrationReport.Blocker("SAME_PROJECT", projects.source.getName()));
        }
        Map<Long, WorkflowDefinition> workflows = workflowDefinitionMapper.queryByCodes(codes).stream()
                .collect(Collectors.toMap(WorkflowDefinition::getCode, Function.identity(), (a, b) -> a));
        for (Long code : codes) {
            WorkflowDefinition workflow = workflows.get(code);
            if (workflow == null || workflow.getProjectCode() != from) {
                // only the workflows of the source project, the access is checked on it
                report.getBlockers().add(new WorkflowMigrationReport.Blocker("NOT_IN_SOURCE_PROJECT",
                        workflow == null ? String.valueOf(code) : workflow.getName()));
                continue;
            }
            if (from != to && workflowDefinitionMapper.queryByDefineName(to, workflow.getName()) != null) {
                report.getBlockers().add(new WorkflowMigrationReport.Blocker("NAME_EXISTS", workflow.getName()));
            }
            Schedule schedule = scheduleMapper.queryByWorkflowDefinitionCode(code);
            report.getWorkflows().add(new WorkflowMigrationReport.WorkflowItem(code, workflow.getName(),
                    workflow.getReleaseState() == null ? null : workflow.getReleaseState().name(),
                    schedule != null && schedule.getReleaseState() == ReleaseState.ONLINE));
        }
        if (!report.getBlockers().isEmpty()) {
            return report;
        }
        List<Long> taskCodes = migrationMapper.queryTaskCodesOfWorkflows(codes);
        report.setTaskCount(taskCodes.size());
        report.setEndedInstanceCount(migrationMapper.countEndedInstancesInOtherProject(codes, to, ENDED_STATES));
        for (WorkflowInstance instance : migrationMapper.queryRunningInstancesInOtherProject(codes, to,
                ENDED_STATES)) {
            report.getRunningInstances().add(new WorkflowMigrationReport.InstanceItem(instance.getId(),
                    instance.getName(), instance.getState() == null ? null : instance.getState().name(),
                    instance.getWorkflowDefinitionCode(), instance.getStartTime()));
        }
        List<TaskDefinition> tasks = taskCodes.isEmpty() ? new ArrayList<>()
                : taskDefinitionMapper.queryByCodeList(taskCodes);
        checkParameters(from, to, workflows.values(), tasks, report);
        checkTaskGroups(from, tasks, report);
        report.getDependents().addAll(dependents(new LinkedHashSet<>(codes), from, to, false));
        return report;
    }

    /**
     * The project parameters the tasks and the workflows use: missing in the target project, or of another value
     */
    private void checkParameters(long from, long to, Collection<WorkflowDefinition> workflows,
                                 List<TaskDefinition> tasks, WorkflowMigrationReport report) {
        Set<String> used = new LinkedHashSet<>();
        for (WorkflowDefinition workflow : workflows) {
            collectReferences(workflow.getGlobalParams(), used);
        }
        for (TaskDefinition task : tasks) {
            collectReferences(task.getTaskParams(), used);
        }
        if (used.isEmpty()) {
            return;
        }
        Map<String, ProjectParameter> target = projectParameterMapper.queryByProjectCode(to).stream()
                .collect(Collectors.toMap(ProjectParameter::getParamName, Function.identity(), (a, b) -> a));
        for (ProjectParameter parameter : projectParameterMapper.queryByProjectCode(from)) {
            if (!used.contains(parameter.getParamName())) {
                continue;
            }
            ProjectParameter existing = target.get(parameter.getParamName());
            if (existing == null) {
                report.getMissingParameters().add(new WorkflowMigrationReport.ParameterItem(parameter.getParamName(),
                        parameter.getParamDataType(), parameter.getParamValue(), null));
            } else if (!String.valueOf(existing.getParamValue()).equals(String.valueOf(parameter.getParamValue()))) {
                report.getDifferentParameters().add(new WorkflowMigrationReport.ParameterItem(
                        parameter.getParamName(), parameter.getParamDataType(), parameter.getParamValue(),
                        existing.getParamValue()));
            }
        }
    }

    static void collectReferences(String text, Set<String> names) {
        if (text == null) {
            return;
        }
        Matcher matcher = PARAMETER_REFERENCE.matcher(text);
        while (matcher.find()) {
            names.add(matcher.group(1));
        }
    }

    private void checkTaskGroups(long from, List<TaskDefinition> tasks, WorkflowMigrationReport report) {
        List<Integer> ids = tasks.stream().map(TaskDefinition::getTaskGroupId).filter(id -> id > 0).distinct()
                .collect(Collectors.toList());
        if (ids.isEmpty()) {
            return;
        }
        Map<Integer, TaskGroup> groups = taskGroupMapper.selectBatchIds(ids).stream()
                .collect(Collectors.toMap(TaskGroup::getId, Function.identity(), (a, b) -> a));
        for (TaskDefinition task : tasks) {
            TaskGroup group = groups.get(task.getTaskGroupId());
            // the task groups of the project, not the global ones (project 0)
            if (group != null && group.getProjectCode() == from) {
                report.getSourceTaskGroups().add(new WorkflowMigrationReport.TaskGroupItem(task.getCode(),
                        task.getName(), group.getId(), group.getName()));
            }
        }
    }

    /**
     * The DEPENDENT tasks (of any project) depending on the workflows with the source project, in the current
     * definitions; with write, their dependency is changed to the target project in the definitions and all the
     * versions, which the running instances read.
     */
    List<WorkflowMigrationReport.DependentItem> dependents(Set<Long> codes, long from, long to, boolean write) {
        List<WorkflowMigrationReport.DependentItem> items = new ArrayList<>();
        Map<Long, Project> projects = new HashMap<>();
        for (TaskDefinition task : taskDefinitionMapper.queryDefinitionsByTaskType(DEPENDENT)) {
            List<Long> depended = new ArrayList<>();
            String rewritten = rewriteDependentParams(task.getTaskParams(), codes, from, to, depended);
            if (rewritten == null) {
                continue;
            }
            Project project = projects.computeIfAbsent(task.getProjectCode(), projectDao::queryByCode);
            for (Long code : depended) {
                items.add(new WorkflowMigrationReport.DependentItem(task.getProjectCode(),
                        project == null ? null : project.getName(), task.getCode(), task.getName(), code));
            }
            if (write) {
                migrationMapper.updateTaskDefinitionParams(task.getId(), rewritten);
            }
        }
        if (write) {
            for (TaskDefinitionLog task : taskDefinitionLogMapper.selectList(
                    new QueryWrapper<TaskDefinitionLog>().eq("task_type", DEPENDENT))) {
                String rewritten = rewriteDependentParams(task.getTaskParams(), codes, from, to, new ArrayList<>());
                if (rewritten != null) {
                    migrationMapper.updateTaskDefinitionLogParams(task.getId(), rewritten);
                }
            }
        }
        return items;
    }

    /**
     * @param depended the workflows depended on, filled
     * @return the parameters of a DEPENDENT task with the projectCode of its items depending on the workflows changed
     *         to the target project, null when it has none
     */
    public static String rewriteDependentParams(String taskParams, Set<Long> codes, long from, long to,
                                                List<Long> depended) {
        if (taskParams == null || taskParams.isEmpty()) {
            return null;
        }
        ObjectNode root;
        try {
            root = JSONUtils.parseObject(taskParams);
        } catch (RuntimeException e) {
            return null;
        }
        if (root == null) {
            return null;
        }
        boolean changed = false;
        for (JsonNode model : root.path("dependence").path("dependTaskList")) {
            for (JsonNode item : model.path("dependItemList")) {
                long code = item.path("definitionCode").asLong();
                if (item.isObject() && codes.contains(code) && item.path("projectCode").asLong() == from) {
                    ((ObjectNode) item).put("projectCode", to);
                    depended.add(code);
                    changed = true;
                }
            }
        }
        return changed ? JSONUtils.toJsonString(root) : null;
    }

    private WorkflowMigrationResult move(User loginUser, Projects projects, WorkflowMigrationReport report,
                                         boolean copyProjectParameters) {
        long from = projects.source.getCode();
        long to = projects.target.getCode();
        List<Long> codes = report.getWorkflows().stream().map(WorkflowMigrationReport.WorkflowItem::getCode)
                .collect(Collectors.toList());
        List<Long> taskCodes = migrationMapper.queryTaskCodesOfWorkflows(codes);
        // only the project codes: the codes, the versions and the release states are kept
        migrationMapper.moveWorkflowDefinitions(codes, from, to);
        migrationMapper.moveWorkflowDefinitionLogs(codes, from, to);
        migrationMapper.moveWorkflowTaskRelations(codes, from, to);
        migrationMapper.moveWorkflowTaskRelationLogs(codes, from, to);
        migrationMapper.moveLineage(codes, from, to);
        if (!taskCodes.isEmpty()) {
            migrationMapper.moveTaskDefinitions(taskCodes, from, to);
            migrationMapper.moveTaskDefinitionLogs(taskCodes, from, to);
            migrationMapper.moveAiConversations(taskCodes, from, to);
            migrationMapper.moveSeatunnelSyncTasks(taskCodes, from, to);
            migrationMapper.moveSeatunnelSyncRelations(taskCodes, from, to);
        }
        // the history; the running instances are written back by the master, they are moved when they end
        int ended = migrationMapper.moveEndedWorkflowInstances(codes, to, ENDED_STATES);
        migrationMapper.moveTaskInstances(codes, to);
        migrationMapper.moveAlerts(codes, to);
        List<WorkflowMigrationReport.DependentItem> dependents =
                dependents(new LinkedHashSet<>(codes), from, to, true);

        WorkflowMigrationResult result = new WorkflowMigrationResult();
        result.setWorkflowCount(codes.size());
        result.setTaskCount(taskCodes.size());
        result.setEndedInstanceCount(ended);
        result.setRunningInstances(report.getRunningInstances());
        result.setDependentCount(dependents.size());
        if (copyProjectParameters) {
            for (WorkflowMigrationReport.ParameterItem parameter : report.getMissingParameters()) {
                copyParameter(loginUser, to, parameter);
                result.getCopiedParameters().add(parameter.getName());
            }
        }
        return result;
    }

    private void copyParameter(User loginUser, long to, WorkflowMigrationReport.ParameterItem item) {
        ProjectParameter parameter = new ProjectParameter();
        try {
            parameter.setCode(CodeGenerateUtils.genCode());
        } catch (CodeGenerateUtils.CodeGenerateException e) {
            throw new ServiceException(Status.WORKFLOW_MIGRATION_ERROR, e.getMessage());
        }
        parameter.setProjectCode(to);
        parameter.setParamName(item.getName());
        parameter.setParamValue(item.getSourceValue());
        parameter.setParamDataType(item.getDataType());
        parameter.setUserId(loginUser.getId());
        parameter.setOperator(loginUser.getId());
        Date now = new Date();
        parameter.setCreateTime(now);
        parameter.setUpdateTime(now);
        projectParameterMapper.insert(parameter);
    }

    private List<WorkflowMigrationReport.WorkflowItem> schedulesOnline(WorkflowMigrationResult result,
                                                                       List<Long> workflowCodes) {
        List<WorkflowMigrationReport.WorkflowItem> online = new ArrayList<>();
        for (Long code : distinct(workflowCodes)) {
            Schedule schedule = scheduleMapper.queryByWorkflowDefinitionCode(code);
            if (schedule != null && schedule.getReleaseState() == ReleaseState.ONLINE) {
                online.add(new WorkflowMigrationReport.WorkflowItem(code, String.valueOf(code), null, true));
            }
        }
        return online;
    }

    /**
     * The Quartz job of an online schedule is keyed by the project id: registered under the target project, then
     * removed from the source one, away from a fire time so that it fires once.
     */
    private void reschedule(Projects projects, WorkflowMigrationReport.WorkflowItem workflow,
                            WorkflowMigrationResult result) {
        Schedule schedule = scheduleMapper.queryByWorkflowDefinitionCode(workflow.getCode());
        try {
            waitForFire(schedule);
            schedulerApi.insertOrUpdateScheduleTask(projects.target.getId(), schedule);
            schedulerApi.deleteScheduleTask(projects.source.getId(), schedule.getId());
            result.setRescheduledCount(result.getRescheduledCount() + 1);
        } catch (Exception e) {
            log.error("Failed to register the schedule {} of the workflow {} in the project {}", schedule.getId(),
                    workflow.getCode(), projects.target.getCode(), e);
            result.getScheduleErrors().add(workflow.getCode() + ": " + e.getMessage());
        }
    }

    private static void waitForFire(Schedule schedule) throws InterruptedException {
        Optional<Long> wait = millisToNextFire(schedule, ZonedDateTime.now());
        if (wait.isPresent() && wait.get() < FIRE_GUARD_MILLIS) {
            Thread.sleep(wait.get() + 1_000L);
        }
    }

    /**
     * @return the milliseconds to the next fire of the schedule, empty when not known
     */
    static Optional<Long> millisToNextFire(Schedule schedule, ZonedDateTime now) {
        try {
            ZoneId zone = schedule.getTimezoneId() == null ? ZoneId.systemDefault()
                    : ZoneId.of(schedule.getTimezoneId());
            return ExecutionTime.forCron(CronUtils.parse2Cron(schedule.getCrontab()))
                    .nextExecution(now.withZoneSameInstant(zone))
                    .map(next -> next.toInstant().toEpochMilli() - now.toInstant().toEpochMilli());
        } catch (Exception e) {
            return Optional.empty();
        }
    }

}
