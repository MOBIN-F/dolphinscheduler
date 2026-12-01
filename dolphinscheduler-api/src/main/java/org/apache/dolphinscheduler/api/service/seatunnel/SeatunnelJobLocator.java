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

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.Project;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.TaskInstance;
import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.dao.repository.ProjectDao;
import org.apache.dolphinscheduler.dao.repository.TaskInstanceDao;
import org.apache.dolphinscheduler.dao.repository.WorkflowInstanceDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;

import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Finds the DolphinScheduler task instance of the running jobs of the SeaTunnel cluster, by the name of the job: the
 * cluster runs one job of a name at a time, the SeaTunnel task refuses to submit a job whose name runs already. The
 * name is the {@code -n} option of the task, else {@code job.name} of its config, else the name of the task.
 */
@Slf4j
@Component
public class SeatunnelJobLocator {

    static final String SEATUNNEL = "SEATUNNEL";

    /** The same as {@code SeatunnelEngineTask.CONFIG_JOB_NAME} of the SeaTunnel task plugin */
    private static final Pattern CONFIG_JOB_NAME =
            Pattern.compile("(?m)(?:^|[{,])\\s*\"?job\\.name\"?\\s*[=:]\\s*(?:\"([^\"]*)\"|([^\\s,#}\"]+))");

    /** The same as {@code SeatunnelEngineTask.OPTION_JOB_NAME} of the SeaTunnel task plugin */
    private static final Pattern OPTION_JOB_NAME =
            Pattern.compile("(?:^|\\s)(?:-n|--name)(?:\\s+|=)(?:'([^']*)'|\"([^\"]*)\"|(\\S+))");

    private final TaskInstanceDao taskInstanceDao;

    private final WorkflowInstanceDao workflowInstanceDao;

    private final ProjectDao projectDao;

    private final ObjectProvider<StorageOperator> storageOperator;

    /**
     * The job name of each running task instance: it does not change while the instance runs, the config of a
     * resource file is read once
     */
    private final Map<Integer, String> jobNames = new ConcurrentHashMap<>();

    @Autowired
    public SeatunnelJobLocator(TaskInstanceDao taskInstanceDao, WorkflowInstanceDao workflowInstanceDao,
                               ProjectDao projectDao, ObjectProvider<StorageOperator> storageOperator) {
        this.taskInstanceDao = taskInstanceDao;
        this.workflowInstanceDao = workflowInstanceDao;
        this.projectDao = projectDao;
        this.storageOperator = storageOperator;
    }

    /**
     * Sets the task instance, the worker, the project and the workflow instance of the jobs; a job of another
     * client keeps none
     */
    public void locate(List<SeatunnelClusterDTO.Job> jobs) {
        if (jobs == null || jobs.isEmpty()) {
            return;
        }
        List<Integer> ids = taskInstanceDao.queryRunningTaskInstanceIds(SEATUNNEL);
        if (ids == null || ids.isEmpty()) {
            jobNames.clear();
            return;
        }
        jobNames.keySet().retainAll(new HashSet<>(ids));
        Map<String, List<TaskInstance>> byJobName = new HashMap<>();
        for (TaskInstance instance : taskInstanceDao.queryByIds(ids)) {
            String name = jobNames.computeIfAbsent(instance.getId(), id -> jobName(instance));
            if (StringUtils.isNotEmpty(name)) {
                byJobName.computeIfAbsent(name, key -> new ArrayList<>()).add(instance);
            }
        }
        Map<SeatunnelClusterDTO.Job, List<TaskInstance>> matched = new HashMap<>();
        for (SeatunnelClusterDTO.Job job : jobs) {
            List<TaskInstance> instances = job.getJobName() == null ? null : byJobName.get(job.getJobName());
            if (instances != null && !instances.isEmpty()) {
                matched.put(job, instances);
            }
        }
        if (matched.isEmpty()) {
            return;
        }
        Set<Integer> workflowInstanceIds = new HashSet<>();
        Set<Long> projectCodes = new HashSet<>();
        matched.values().forEach(instances -> {
            TaskInstance latest = latest(instances);
            workflowInstanceIds.add(latest.getWorkflowInstanceId());
            if (latest.getProjectCode() != null) {
                projectCodes.add(latest.getProjectCode());
            }
        });
        Map<Integer, WorkflowInstance> workflows = new HashMap<>();
        for (WorkflowInstance workflow : workflowInstanceDao.queryByIds(workflowInstanceIds)) {
            workflows.put(workflow.getId(), workflow);
        }
        Map<Long, String> projects = new HashMap<>();
        for (Project project : projectDao.queryByCodes(projectCodes)) {
            projects.put(project.getCode(), project.getName());
        }
        matched.forEach((job, instances) -> {
            TaskInstance latest = latest(instances);
            WorkflowInstance workflow = workflows.get(latest.getWorkflowInstanceId());
            job.setTaskInstanceId(latest.getId());
            job.setTaskName(latest.getName());
            job.setTaskCode(latest.getTaskCode());
            job.setWorkerHost(latest.getHost());
            job.setWorkflowInstanceId(latest.getWorkflowInstanceId());
            job.setWorkflowInstanceName(workflow == null ? null : workflow.getName());
            job.setWorkflowDefinitionCode(workflow == null ? null : workflow.getWorkflowDefinitionCode());
            Long projectCode = latest.getProjectCode() != null ? latest.getProjectCode()
                    : workflow == null ? null : workflow.getProjectCode();
            job.setProjectCode(projectCode);
            job.setProjectName(projectCode == null ? null : projects.get(projectCode));
            // e.g. the instance of a worker that died, which was not updated
            job.setStaleInstances(instances.size() - 1);
        });
    }

    private static TaskInstance latest(Collection<TaskInstance> instances) {
        return instances.stream().max(Comparator.comparingInt(TaskInstance::getId)).orElseThrow(
                IllegalStateException::new);
    }

    /**
     * @return the name of the job of the task instance in the cluster, as the SeaTunnel task names it
     */
    private String jobName(TaskInstance instance) {
        String others = null;
        String config = null;
        try {
            ObjectNode params = JSONUtils.parseObject(instance.getTaskParams());
            if (params != null) {
                others = params.path("others").asText(null);
                TaskDefinition definition = new TaskDefinition();
                definition.setTaskParams(instance.getTaskParams());
                config = SeatunnelTaskConfigs.read(definition, storageOperator.getIfAvailable());
            }
        } catch (Exception e) {
            log.debug("Read the config of the SeaTunnel task instance {} failed", instance.getId(), e);
        }
        return jobName(config, others, instance.getName());
    }

    /**
     * @return the {@code -n} option, else {@code job.name} of the config, else the name of the task
     */
    static String jobName(String config, String others, String taskName) {
        if (others != null) {
            Matcher matcher = OPTION_JOB_NAME.matcher(others);
            if (matcher.find()) {
                return firstNonNull(matcher.group(1), matcher.group(2), matcher.group(3));
            }
        }
        if (config != null) {
            Matcher matcher = CONFIG_JOB_NAME.matcher(config);
            if (matcher.find()) {
                return firstNonNull(matcher.group(1), matcher.group(2));
            }
        }
        return taskName;
    }

    private static String firstNonNull(String... values) {
        for (String value : values) {
            if (value != null) {
                return value;
            }
        }
        return null;
    }
}
