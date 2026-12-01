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
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.api.enums.ExecuteType;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ExecutorService;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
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

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;

@Slf4j
@Service
public class SeatunnelRestoreServiceImpl implements SeatunnelRestoreService {

    private static final String SEATUNNEL = "SEATUNNEL";

    /**
     * The app links of the SeaTunnel task plugin ({@code SeatunnelEngineTask})
     */
    static final String SAVEPOINT_APP_LINK = "seatunnel-savepoint:";

    static final String JOB_APP_LINK = "seatunnel-job:";

    private final SeatunnelSavepointBatchDao batchDao;

    private final TaskInstanceDao taskInstanceDao;

    private final WorkflowInstanceDao workflowInstanceDao;

    private final ProjectDao projectDao;

    private final ExecutorService executorService;

    public SeatunnelRestoreServiceImpl(SeatunnelSavepointBatchDao batchDao, TaskInstanceDao taskInstanceDao,
                                       WorkflowInstanceDao workflowInstanceDao, ProjectDao projectDao,
                                       ExecutorService executorService) {
        this.batchDao = batchDao;
        this.taskInstanceDao = taskInstanceDao;
        this.workflowInstanceDao = workflowInstanceDao;
        this.projectDao = projectDao;
        this.executorService = executorService;
    }

    @Override
    public List<Integer> runningSeatunnelTaskInstances() {
        try {
            return taskInstanceDao.queryRunningTaskInstanceIds(SEATUNNEL);
        } catch (Exception e) {
            log.warn("Query the running SeaTunnel task instances failed", e);
            return Collections.emptyList();
        }
    }

    @Override
    public void recordBatch(User loginUser, List<Integer> taskInstanceIds, List<SeatunnelSavepointResult> results,
                            Map<String, SeatunnelClusterDTO.Job> running) {
        List<BatchJob> jobs = results.stream()
                .filter(SeatunnelSavepointResult::isSuccess)
                .map(result -> {
                    SeatunnelClusterDTO.Job job = running == null ? null : running.get(result.getJobId());
                    return new BatchJob(result.getJobId(), result.getJobName(),
                            job == null ? null : job.getTaskInstanceId(),
                            job == null ? null : job.getWorkerHost(), engineNodes(job));
                })
                .collect(Collectors.toList());
        try {
            batchDao.insert(SeatunnelSavepointBatch.builder()
                    .operatorId(loginUser.getId())
                    .operatorName(loginUser.getUserName())
                    .createTime(new Date())
                    .jobs(JSONUtils.toJsonString(jobs))
                    .taskInstanceIds(JSONUtils.toJsonString(taskInstanceIds))
                    .build());
        } catch (Exception e) {
            log.warn("Record the stop of the SeaTunnel cluster with a savepoint failed, the restore will not know it: "
                    + "run seatunnel_savepoint_batch_*.sql of the deployment package", e);
        }
    }

    private static List<String> engineNodes(SeatunnelClusterDTO.Job job) {
        if (job == null || job.getEngineNodes() == null) {
            return Collections.emptyList();
        }
        return job.getEngineNodes().stream()
                .map(node -> node.getPort() == null ? node.getHost() : node.getHost() + ":" + node.getPort())
                .collect(Collectors.toList());
    }

    @Override
    public List<SeatunnelRestoreCandidates.Item> pendingRestores(User loginUser) {
        SeatunnelRestoreCandidates candidates;
        try {
            candidates = candidates(loginUser);
        } catch (ServiceException e) {
            if (e.getCode() == Status.SEATUNNEL_SAVEPOINT_BATCH_TABLE_MISSING.getCode()) {
                // the batches are not recorded, there is nothing to restore with one click
                return Collections.emptyList();
            }
            throw e;
        }
        return candidates.getItems().stream()
                .filter(item -> item.getStatus() == SeatunnelRestoreCandidates.Status.RESTORABLE
                        || item.getStatus() == SeatunnelRestoreCandidates.Status.SAVEPOINT_PENDING)
                .collect(Collectors.toList());
    }

    @Override
    public SeatunnelRestoreCandidates candidates(User loginUser) {
        checkAdmin(loginUser);
        Optional<SeatunnelSavepointBatch> last;
        try {
            last = batchDao.queryLast();
        } catch (Exception e) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_BATCH_TABLE_MISSING,
                    ExceptionUtils.getRootCauseMessage(e));
        }
        SeatunnelRestoreCandidates candidates = new SeatunnelRestoreCandidates();
        if (!last.isPresent()) {
            return candidates;
        }
        SeatunnelSavepointBatch batch = last.get();
        candidates.setBatchId(batch.getId());
        candidates.setBatchTime(batch.getCreateTime());
        candidates.setOperatorName(batch.getOperatorName());

        List<BatchJob> jobs = parse(batch.getJobs(), new TypeReference<List<BatchJob>>() {
        });
        List<Integer> ids = parse(batch.getTaskInstanceIds(), new TypeReference<List<Integer>>() {
        });
        List<TaskInstance> taskInstances = ids.isEmpty() ? Collections.emptyList() : taskInstanceDao.queryByIds(ids);
        Map<String, TaskInstance> bySavepoint = new HashMap<>();
        java.util.Set<Integer> stillRunning = new java.util.HashSet<>();
        for (TaskInstance taskInstance : taskInstances) {
            String appLink = taskInstance.getAppLink();
            if (appLink != null && appLink.startsWith(SAVEPOINT_APP_LINK)) {
                bySavepoint.put(appLink.substring(SAVEPOINT_APP_LINK.length()).trim(), taskInstance);
            } else if (taskInstance.getState() == TaskExecutionStatus.RUNNING_EXECUTION) {
                stillRunning.add(taskInstance.getId());
            }
        }
        boolean stopping = !stillRunning.isEmpty();
        Map<Integer, WorkflowInstance> workflows = new HashMap<>();
        Map<Long, String> projects = new HashMap<>();
        for (BatchJob job : jobs) {
            SeatunnelRestoreCandidates.Item item = new SeatunnelRestoreCandidates.Item();
            item.setJobId(job.getJobId());
            item.setJobName(job.getJobName());
            item.setWorkerHost(job.getWorkerHost());
            if (job.getEngineNodes() != null) {
                item.setEngineNodes(new ArrayList<>(job.getEngineNodes()));
            }
            TaskInstance taskInstance = bySavepoint.get(job.getJobId());
            if (taskInstance == null) {
                // the task instance of the job is known since the batches record it: only its own stop is waited
                boolean pending = job.getTaskInstanceId() != null ? stillRunning.contains(job.getTaskInstanceId())
                        : stopping;
                item.setStatus(pending ? SeatunnelRestoreCandidates.Status.SAVEPOINT_PENDING
                        : SeatunnelRestoreCandidates.Status.NOT_DS_JOB);
                candidates.getItems().add(item);
                continue;
            }
            item.setTaskInstanceId(taskInstance.getId());
            item.setTaskName(taskInstance.getName());
            if (StringUtils.isNotBlank(taskInstance.getHost())) {
                item.setWorkerHost(taskInstance.getHost());
            }
            item.setSavepointTime(taskInstance.getEndTime());
            WorkflowInstance workflowInstance = workflows.computeIfAbsent(taskInstance.getWorkflowInstanceId(),
                    workflowInstanceDao::queryById);
            if (workflowInstance != null) {
                item.setWorkflowInstanceId(workflowInstance.getId());
                item.setWorkflowInstanceName(workflowInstance.getName());
                item.setWorkflowInstanceState(workflowInstance.getState() == null ? null
                        : workflowInstance.getState().name());
                item.setProjectCode(workflowInstance.getProjectCode());
                item.setProjectName(projects.computeIfAbsent(workflowInstance.getProjectCode(), this::projectName));
            }
            item.setStatus(status(taskInstance, workflowInstance, job.getJobId()));
            candidates.getItems().add(item);
        }
        return candidates;
    }

    private SeatunnelRestoreCandidates.Status status(TaskInstance taskInstance, WorkflowInstance workflowInstance,
                                                     String jobId) {
        if (taskInstanceDao.existsTaskInstanceByAppLinkAfter(taskInstance.getTaskCode(), JOB_APP_LINK + jobId,
                taskInstance.getId())) {
            return SeatunnelRestoreCandidates.Status.USED;
        }
        if (taskInstanceDao.existsActiveTaskInstanceAfter(taskInstance.getTaskCode(), taskInstance.getId())) {
            return SeatunnelRestoreCandidates.Status.RUNNING;
        }
        if (workflowInstance == null || workflowInstance.getState() == null
                || !(workflowInstance.getState().isStopped() || workflowInstance.getState().isPaused())) {
            return SeatunnelRestoreCandidates.Status.NOT_STOPPED;
        }
        return SeatunnelRestoreCandidates.Status.RESTORABLE;
    }

    @Override
    public List<SeatunnelRestoreResult> restore(User loginUser, Collection<Integer> workflowInstanceIds) {
        SeatunnelRestoreCandidates candidates = candidates(loginUser);
        Map<Integer, String> restorable = new LinkedHashMap<>();
        Map<Integer, String> others = new HashMap<>();
        for (SeatunnelRestoreCandidates.Item item : candidates.getItems()) {
            if (item.getWorkflowInstanceId() == null) {
                continue;
            }
            if (item.getStatus() == SeatunnelRestoreCandidates.Status.RESTORABLE) {
                restorable.put(item.getWorkflowInstanceId(), item.getWorkflowInstanceName());
            } else {
                others.put(item.getWorkflowInstanceId(), item.getStatus().name());
            }
        }
        List<SeatunnelRestoreResult> results = new ArrayList<>();
        for (Integer id : new LinkedHashSet<>(workflowInstanceIds)) {
            if (!restorable.containsKey(id)) {
                results.add(new SeatunnelRestoreResult(id, null, false, others.containsKey(id)
                        ? "not restorable: " + others.get(id)
                        : "not a workflow instance of the last stop of the SeaTunnel cluster"));
                continue;
            }
            try {
                executorService.controlWorkflowInstance(loginUser, id, ExecuteType.RECOVER_SUSPENDED_PROCESS, true);
                results.add(new SeatunnelRestoreResult(id, restorable.get(id), true, null));
            } catch (Exception e) {
                log.warn("Recover the workflow instance {} restoring the SeaTunnel savepoints failed", id, e);
                results.add(new SeatunnelRestoreResult(id, restorable.get(id), false,
                        StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getSimpleName())));
            }
        }
        log.info("User {} restored the SeaTunnel cluster: {}", loginUser.getUserName(), results);
        return results;
    }

    private String projectName(Long projectCode) {
        if (projectCode == null) {
            return null;
        }
        Project project = projectDao.queryByCode(projectCode);
        return project == null ? null : project.getName();
    }

    private static <T> List<T> parse(String json, TypeReference<List<T>> type) {
        if (StringUtils.isBlank(json)) {
            return Collections.emptyList();
        }
        try {
            List<T> list = JSONUtils.parseObject(json, type);
            return list == null ? Collections.emptyList() : list;
        } catch (Exception e) {
            return Collections.emptyList();
        }
    }

    private static void checkAdmin(User loginUser) {
        if (loginUser == null || loginUser.getUserType() != UserType.ADMIN_USER) {
            throw new ServiceException(Status.SEATUNNEL_SAVEPOINT_NOT_AUTHORIZED);
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    // where the job ran is written when it is known: the batches recorded before have the id and the name only
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    static class BatchJob {

        private String jobId;

        private String jobName;

        /**
         * The DolphinScheduler task instance of the job, null when not known
         */
        private Integer taskInstanceId;

        /**
         * host:port of the DolphinScheduler worker of the job when it was stopped, null in a batch recorded before
         */
        private String workerHost;

        /**
         * The nodes of the cluster which ran the job when it was stopped, null in a batch recorded before
         */
        private List<String> engineNodes;

        BatchJob(String jobId, String jobName) {
            this(jobId, jobName, null, null, null);
        }
    }
}
